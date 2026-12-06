"""Consumidor por perfil (R4): G3, G7, G8 ou atuador.

Cada perfil assina so os filtros que a ACL permite, usa client_id FIXO e sessao
persistente (clean_session=False), e deduplica por event_id / command_id.

Exemplos (MQTT_PASSWORD vem do mosquitto/credenciais.env):
    MQTT_PASSWORD=... python tools/subscriber.py --perfil g3
    MQTT_PASSWORD=... python tools/subscriber.py --perfil g7 --zonas norte,sul
    MQTT_PASSWORD=... python tools/subscriber.py --perfil atuador --atuador-id sirene-norte-1 --zonas norte
    ... --endpoint norte=127.0.0.1:1883   (fora do Docker, com o profile dev)
"""
import argparse
import json
import os
import signal
import threading
from collections import Counter, OrderedDict

import paho.mqtt.client as mqtt

ZONAS = ("norte", "sul", "centro")

# usuario e filtros (iguais aos da ACL em mosquitto/gerar_credenciais.py)
PERFIS = {
    "g3": {"usuario": "consumidor-g3", "filtros": ["entrega/#"]},
    "g8": {"usuario": "consumidor-g8", "filtros": ["entrega/#"]},
    "g7": {"usuario": "consumidor-g7", "filtros": ["entrega/#", "city/+/actuators/+/ack"]},
    "atuador": {"usuario": "atuador-{id}", "filtros": ["city/{zona}/actuators/{id}"]},
}


class Consumidor:
    """Logica pura (sem rede): recebe topico+payload, devolve as publicacoes a fazer."""

    def __init__(self, perfil, zona, max_vistos=10_000):
        self.perfil = perfil
        self.zona = zona
        self.max_vistos = max_vistos
        self.vistos = OrderedDict()
        self.stats = Counter()
        self.por_zona = Counter()
        self._lock = threading.Lock()

    def _novo(self, chave):
        with self._lock:
            if chave in self.vistos:
                return False
            self.vistos[chave] = None
            if len(self.vistos) > self.max_vistos:
                self.vistos.popitem(last=False)
            return True

    def processar(self, topico, payload):
        """Devolve [(topico, payload)] a publicar (so o atuador publica: o ACK do comando)."""
        try:
            doc = json.loads(payload)
            chave = self._chave(topico, doc)
        except (ValueError, KeyError, TypeError):
            self.stats["invalidas"] += 1
            return []

        novo = self._novo(chave)
        if not novo:
            self.stats["duplicadas"] += 1
        else:
            self.stats["recebidas"] += 1
            partes = topico.split("/")
            self.por_zona[partes[1] if len(partes) > 1 else "?"] += 1
            print(f"{self.perfil} RECEBEU {topico} {chave}", flush=True)

        if self.perfil == "atuador":
            # Comando repetido (at-least-once): confirma de novo, mas nao executa de novo
            if novo:
                print(f"atuador EXECUTOU {doc['action']} ({doc['command_id']})", flush=True)
            ack = {"command_id": doc["command_id"], "state": "EXECUTED"}
            return [(topico + "/ack", json.dumps(ack))]
        return []

    def _chave(self, topico, doc):
        if topico.startswith("entrega/"):
            return doc["event_id"]
        if topico.endswith("/ack"):
            return f"ack:{doc['command_id']}:{doc['state']}"
        return doc["command_id"]  # comando para o atuador


# ---------------------------------------------------------------- rede
def criar_cliente(perfil_nome, zona, host, porta, usuario, senha, atuador_id):
    filtros = [f.format(zona=zona, id=atuador_id) for f in PERFIS[perfil_nome]["filtros"]]
    consumidor = Consumidor(perfil_nome, zona)
    client = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2,
        client_id=f"{usuario}-{zona}",  # fixo: o broker retoma a sessao e entrega o que ficou na fila
        clean_session=False,
    )
    client.username_pw_set(usuario, senha)
    client.reconnect_delay_set(1, 30)

    def on_connect(c, ud, flags, rc, props):
        if rc.is_failure:
            print(f"[{zona}] conexao recusada: {rc}", flush=True)
            return
        for f in filtros:
            c.subscribe(f, qos=1)
        print(f"[{zona}] {usuario} conectado (sessao anterior: {flags.session_present}) assinando {filtros}", flush=True)

    def on_subscribe(c, ud, mid, reason_codes, props):
        for rc in reason_codes:
            if rc.is_failure:
                print(f"[{zona}] ASSINATURA NEGADA pela ACL: {rc}", flush=True)

    def on_message(c, ud, msg):
        for topico, payload in consumidor.processar(msg.topic, msg.payload):
            c.publish(topico, payload, qos=1)

    client.on_connect, client.on_subscribe, client.on_message = on_connect, on_subscribe, on_message
    client.connect_async(host, porta)
    client.loop_start()
    return client, consumidor


def parse_endpoints(zonas, valores):
    """--endpoint norte=127.0.0.1:1883 ; sem ele: mqtt-<zona>:1883 (nome do proxy do G2)."""
    mapa = {z: (f"mqtt-{z}", 1883) for z in zonas}
    for v in valores:
        zona, _, end = v.partition("=")
        host, _, porta = end.partition(":")
        mapa[zona] = (host, int(porta or 1883))
    return mapa


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--perfil", choices=PERFIS, required=True)
    ap.add_argument("--zonas", default=",".join(ZONAS))
    ap.add_argument("--atuador-id", help="so para o perfil atuador, ex.: sirene-norte-1")
    ap.add_argument("--endpoint", action="append", default=[], help="zona=host:porta")
    args = ap.parse_args()

    if args.perfil == "atuador" and not args.atuador_id:
        ap.error("o perfil atuador precisa de --atuador-id")
    senha = os.getenv("MQTT_PASSWORD")
    if not senha:
        ap.error("defina MQTT_PASSWORD (veja mosquitto/credenciais.env)")

    zonas = [z.strip() for z in args.zonas.split(",") if z.strip()]
    usuario = PERFIS[args.perfil]["usuario"].format(id=args.atuador_id)
    mapa = parse_endpoints(zonas, args.endpoint)

    parar = threading.Event()
    signal.signal(signal.SIGINT, lambda *_: parar.set())
    signal.signal(signal.SIGTERM, lambda *_: parar.set())

    conexoes = [criar_cliente(args.perfil, z, *mapa[z], usuario, senha, args.atuador_id) for z in zonas]
    parar.wait()

    for client, consumidor in conexoes:
        client.disconnect()
        client.loop_stop()
        print(f"Resumo [{consumidor.zona}]:", dict(consumidor.stats), dict(consumidor.por_zona), flush=True)


if __name__ == "__main__":
    main()
