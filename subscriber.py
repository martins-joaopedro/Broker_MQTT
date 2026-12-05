"""Subscriber que simula UM OU MAIS GRUPOS consumidores do G2 (G3, G7, G8, atuadores).

Cada grupo tem seu perfil em topics.PERFIS (filtros de tópico + QoS) e, em cada região, um
client_id fixo "{GRUPO}-{regiao}" com sessão persistente: o broker mantém uma fila própria
para cada grupo, e se o grupo cair, recebe o que ficou pendente quando voltar.

Escolha os grupos com a variável GRUPOS (padrão G3,G7,G8). Exemplos:
    GRUPOS=G3 python subscriber.py            # só como o G3
    GRUPOS=G7,ATUADOR python subscriber.py
"""
import json
import os
import signal
import threading
from collections import Counter, OrderedDict

import paho.mqtt.client as mqtt

import topics

MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))


def parse_brokers(valor):
    """Aceita 'host', 'host:porta' ou 'nome=host:porta', separados por virgula.

    Dentro do Docker:  haproxy-norte,haproxy-sul,haproxy-centro
    Fora do Docker:    norte=localhost:1883,sul=localhost:1884,centro=localhost:1885
    """
    brokers = []
    for item in valor.split(","):
        item = item.strip()
        if not item:
            continue
        nome, sep, endereco = item.partition("=")
        if not sep:
            nome, endereco = None, item
        host, _, porta = endereco.partition(":")
        brokers.append((nome or host.removeprefix("haproxy-"), host, int(porta) if porta else MQTT_PORT))
    nomes = [b[0] for b in brokers]
    if len(nomes) != len(set(nomes)):
        raise SystemExit(f"Nomes de broker repetidos em BROKERS: {nomes}")  # client_id colidiria
    return brokers


def parse_grupos(valor):
    nomes = [n.strip().upper() for n in valor.split(",") if n.strip()]
    desconhecidos = [n for n in nomes if n not in topics.PERFIS]
    if desconhecidos:
        raise SystemExit(f"Grupo(s) desconhecido(s) em GRUPOS: {desconhecidos}. Perfis: {list(topics.PERFIS)}")
    if len(nomes) != len(set(nomes)):
        raise SystemExit(f"Grupos repetidos em GRUPOS: {nomes}")  # client_id colidiria
    return nomes


# Um HAProxy por região (cada um na frente de um cluster EMQX)
BROKERS = parse_brokers(os.getenv("BROKERS", "haproxy-norte,haproxy-sul,haproxy-centro"))
MAX_VISTOS = int(os.getenv("MAX_VISTOS", "10000"))

parar = threading.Event()


class Consumidor:
    """Estado de um grupo consumidor: dedup entre regiões e contadores."""

    def __init__(self, nome, perfil):
        self.nome = nome
        self.topicos = list(perfil["assina"])      # [(filtro, qos), ...]
        self._vistos = OrderedDict()
        self._lock = threading.Lock()
        self.por_tipo = Counter()    # mensagens que CHEGARAM, por fila (inclui repetidas)
        self.por_broker = Counter()  # eventos únicos, por região em que chegaram
        self.por_zona = Counter()    # eventos únicos, por zona (vem do tópico)
        self.stats = Counter()       # recebidas (únicas), duplicadas, invalidas

    def ja_visto(self, event_id):
        with self._lock:
            if event_id in self._vistos:
                return True
            self._vistos[event_id] = None
            if len(self._vistos) > MAX_VISTOS:
                self._vistos.popitem(last=False)
            return False

    def contar(self, contador, chave):
        with self._lock:
            contador[chave] += 1

    def resumo(self):
        with self._lock:
            return {
                **self.stats,
                "por_tipo": dict(self.por_tipo),
                "por_broker": dict(self.por_broker),
                "por_zona": dict(self.por_zona),
            }


# ---------- Callbacks MQTT (userdata = (Consumidor, regiao)) ----------
def on_connect(client, userdata, flags, reason_code, properties):
    consumidor, regiao = userdata
    if reason_code.is_failure:
        print(f"{consumidor.nome} falha ao conectar em {regiao}: {reason_code}", flush=True)
        return
    # Reassinar a cada (re)conexão é inofensivo e garante a assinatura
    client.subscribe(consumidor.topicos)
    filtros = [f for f, _ in consumidor.topicos]
    print(f"{consumidor.nome} conectado em [{regiao}] assinando {filtros}", flush=True)


def on_disconnect(client, userdata, flags, reason_code, properties):
    consumidor, regiao = userdata
    if not parar.is_set():
        print(f"{consumidor.nome} perdeu conexão com [{regiao}] ({reason_code}), reconectando...", flush=True)


def _tratar_evento(consumidor, regiao, zona, msg):
    """Filas do G2 (entrega/...): JSON de evento, deduplicado por event_id entre regiões."""
    try:
        ev = json.loads(msg.payload)
        event_id, status = ev["event_id"], ev["status"]
    except (ValueError, KeyError, TypeError):
        consumidor.contar(consumidor.stats, "invalidas")
        print(f"{consumidor.nome} recebeu mensagem invalida em [{regiao}]", flush=True)
        return

    # Reentrega QoS 1 ou o mesmo evento por duas regiões (failover do sensor) pode repetir
    if consumidor.ja_visto(event_id):
        consumidor.contar(consumidor.stats, "duplicadas")
        print(f"{consumidor.nome} DUPLICADA {event_id} (via [{regiao}])", flush=True)
        return

    consumidor.contar(consumidor.stats, "recebidas")
    consumidor.contar(consumidor.por_broker, regiao)
    consumidor.contar(consumidor.por_zona, zona)
    print(
        f"{consumidor.nome} RECEBEU [{status}] {event_id} "
        f"zona={zona} via broker=[{regiao}] topico={msg.topic}",
        flush=True,
    )


def on_message(client, userdata, msg):
    consumidor, regiao = userdata
    tipo, zona = topics.classificar(msg.topic)
    consumidor.contar(consumidor.por_tipo, tipo)

    if tipo in topics.TIPOS_EVENTO:
        _tratar_evento(consumidor, regiao, zona, msg)
        return

    # Status de sensor/atuador, comando de atuador, dead-letter: não têm event_id, sem dedup
    corpo = msg.payload[:80].decode("utf-8", "replace")
    print(f"{consumidor.nome} [{tipo}] zona={zona} via broker=[{regiao}] topico={msg.topic} {corpo}", flush=True)


# ---------- Conexão ----------
def criar_consumidores(nomes):
    return [Consumidor(nome, topics.PERFIS[nome]) for nome in nomes]


def criar_cliente(consumidor, regiao, host, porta):
    client = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2,
        client_id=f"{consumidor.nome}-{regiao}",  # fixo: permite retomar a sessão (a fila do grupo)
        clean_session=False,
        userdata=(consumidor, regiao),
    )
    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_message = on_message
    client.reconnect_delay_set(1, 30)

    # connect_async + loop_start: cada conexão tenta e reconecta sozinha,
    # então um broker fora do ar não bloqueia os demais nem a inicialização
    client.connect_async(host, porta)
    client.loop_start()
    return client


def main():
    signal.signal(signal.SIGTERM, lambda *_: parar.set())
    signal.signal(signal.SIGINT, lambda *_: parar.set())

    consumidores = criar_consumidores(parse_grupos(os.getenv("GRUPOS", "G3,G7,G8")))
    clientes = [criar_cliente(c, *broker) for c in consumidores for broker in BROKERS]

    nomes = ", ".join(c.nome for c in consumidores)
    print(f"{nomes} consumindo de {len(BROKERS)} regioes ({len(clientes)} conexoes).", flush=True)
    parar.wait()

    print("Encerrando subscriber...", flush=True)
    for client in clientes:
        client.disconnect()  # primeiro envia o DISCONNECT...
        client.loop_stop()  # ...depois para a thread de rede

    for c in consumidores:
        print(f"Resumo {c.nome}:", c.resumo(), flush=True)


if __name__ == "__main__":
    main()