import json
import os
import signal
import threading
from collections import Counter, OrderedDict

import paho.mqtt.client as mqtt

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


# Um HAProxy por região (cada um na frente de um cluster EMQX)
BROKERS = parse_brokers(os.getenv("BROKERS", "haproxy-norte,haproxy-sul,haproxy-centro"))
MAX_VISTOS = int(os.getenv("MAX_VISTOS", "10000"))

# Tópicos de interesse de cada grupo. Ajuste conforme o papel de cada um,
# ex.: "G7": ["entrega/norte/#", "entrega/sul/#"]
GRUPOS = {
    "G3": ["entrega/#"],
    "G7": ["entrega/#"],
}

# entrega/# recebe eventos processados pelo G2.
# regional/# recebe alertas encaminhados pelas bridges entre regiões.
TOPICOS = (("entrega/#", 1), ("regional/#", 1))
MAX_EVENTOS_VISTOS = 10000
parar = threading.Event()


class Consumidor:
    """Estado de um grupo consumidor: dedup entre regiões e contadores."""

    def __init__(self, nome, topicos):
        self.nome = nome
        self.topicos = topicos
        self._vistos = OrderedDict()
        self._lock = threading.Lock()
        self.por_broker = Counter()  # por qual região (broker) a mensagem chegou
        self.por_zona = Counter()  # de qual zona é o evento (vem do tópico)
        self.stats = Counter()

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
    for topico in consumidor.topicos:
        client.subscribe(topico, qos=1)
    print(f"{consumidor.nome} conectado em [{regiao}] assinando {consumidor.topicos}", flush=True)


def on_disconnect(client, userdata, flags, reason_code, properties):
    consumidor, regiao = userdata
    if not parar.is_set():
        print(f"{consumidor.nome} perdeu conexão com [{regiao}] ({reason_code}), reconectando...", flush=True)


def on_message(client, userdata, msg):
    consumidor, regiao = userdata
    try:
        ev = json.loads(msg.payload)
        event_id, status = ev["event_id"], ev["status"]
    except (ValueError, KeyError, TypeError):
        consumidor.contar(consumidor.stats, "invalidas")
        print(f"{consumidor.nome} recebeu mensagem invalida em [{regiao}]", flush=True)
        return

    # entrega/{zone_id}/{metric_type}
    partes = msg.topic.split("/")
    zona = partes[1] if len(partes) > 1 else "?"

    # Reentrega QoS 1 (ou futura bridge entre clusters) pode repetir o evento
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


# ---------- Conexão ----------
def criar_cliente(consumidor, regiao, host, porta):
    client = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2,
        client_id=f"{consumidor.nome}-{regiao}",  # fixo: permite retomar a sessão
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

    consumidores = [Consumidor(nome, topicos) for nome, topicos in GRUPOS.items()]
    clientes = [criar_cliente(c, *broker) for c in consumidores for broker in BROKERS]

    print(f"{', '.join(GRUPOS)} consumindo de {len(BROKERS)} regioes ({len(clientes)} conexoes).", flush=True)
    parar.wait()

    print("Encerrando subscriber...", flush=True)
    for client in clientes:
        client.disconnect()  # primeiro envia o DISCONNECT...
        client.loop_stop()  # ...depois para a thread de rede

    for c in consumidores:
        print(f"Resumo {c.nome}:", c.resumo(), flush=True)


if __name__ == "__main__":
    main()
