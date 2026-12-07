#!/usr/bin/env python3
"""Simulador de sensores para testar o G2 (ingestao -> fila -> entrega -> ACK).

Publica eventos no contrato do G2 em city/<zona>/telemetry/<metric_type> (ou
city/<zona>/alerts/critical para CRITICAL_ALERT) e, ao mesmo tempo, escuta:
  - ack/<zona>/#   (DELIVERED / DUPLICATE / REJECTED vindos do G2)
  - entrega/<zona>/# (o que o G2 republicou)

Cenarios (--cenario):
  normal     N eventos NORMAL                         -> esperado: N x DELIVERED
  misto      mistura NORMAL/WARNING/CRITICAL_ALERT    -> criticos saem primeiro na entrega
  critico    so CRITICAL_ALERT                        -> publicados em alerts/critical
  duplicado  cada evento enviado 2x                   -> 1 DELIVERED + 1 DUPLICATE (ou so 1 se ainda pendente)
  invalido   JSON quebrado, campo faltando, status desconhecido, metric_type com "/"
             -> REJECTED (ou sem ACK quando nao ha como identificar o sensor)
  rajada     N eventos o mais rapido possivel         -> testa fila cheia (use --n 2000 e MAX_FILA baixo)
  status     mensagens de status do sensor            -> G2 so imprime "STATUS DO SENSOR"
  todos      roda todos os cenarios acima em sequencia

Exemplos (fora do Docker, usando as portas publicadas pelos proxies):
    python sensores_teste.py --zona norte --cenario normal --n 5
    python sensores_teste.py --zona sul --cenario misto --n 12
    python sensores_teste.py --zona centro --cenario invalido
    python sensores_teste.py --zona norte --cenario todos
    python sensores_teste.py --host mqtt-g2 --porta 1883 --zona norte --cenario normal   (dentro do Docker)
"""
import argparse
import json
import random
import sys
import threading
import time
import uuid
from collections import Counter

import paho.mqtt.client as mqtt

# zona curta (topico) -> (zone_id do evento, porta publicada no host pelo proxy)
ZONAS = {
    "norte": ("zona-norte-jf", 1883),
    "sul": ("zona-sul-jf", 1884),
    "centro": ("zona-centro-jf", 1885),
}

# metric_type -> (unidade, limite WARNING, limite CRITICAL, faixa normal (min, max))
METRICAS = {
    "river_level_cm": ("cm", 250, 400, (80, 220)),
    "rainfall_mm": ("mm", 30, 80, (0, 25)),
    "temperature_c": ("C", 35, 42, (18, 32)),
    "air_quality_pm25": ("ug/m3", 55, 150, (5, 45)),
}


# ---------------------------------------------------------------- geracao de eventos
class Gerador:
    def __init__(self, zona):
        self.zona = zona
        self.zone_id = ZONAS[zona][0]
        self.seq = 0
        self.rodada = uuid.uuid4().hex[:6]  # evita colidir com event_id de execucoes anteriores

    def evento(self, status="NORMAL", metrica=None, **extra):
        self.seq += 1
        metrica = metrica or random.choice(list(METRICAS))
        unidade, warn, crit, (vmin, vmax) = METRICAS[metrica]
        if status == "NORMAL":
            valor = round(random.uniform(vmin, vmax), 1)
        elif status == "WARNING":
            valor = round(random.uniform(warn, crit), 1)
        else:
            valor = round(crit * random.uniform(1.0, 1.3), 1)
        ev = {
            "event_id": f"evt-{self.zona}-{self.rodada}-{self.seq}",
            "sensor_id": f"sensor-{metrica.split('_')[0]}-{self.zona}-1",
            "zone_id": self.zone_id,
            "metric_type": metrica,
            "value": valor,
            "unit": unidade,
            "timestamp": int(time.time() * 1000),
            "status": status,
            "vector_clock": {f"fog_node_{self.zona}": self.seq},
        }
        ev.update(extra)
        return ev

    def topico(self, ev):
        if ev.get("status") == "CRITICAL_ALERT":
            return f"city/{self.zona}/alerts/critical"
        return f"city/{self.zona}/telemetry/{ev.get('metric_type', 'desconhecido')}"


# ---------------------------------------------------------------- cliente
class Simulador:
    def __init__(self, host, porta, zona, ouvir=True, mostrar_entrega=True):
        self.zona = zona
        self.gen = Gerador(zona)
        self.acks = Counter()
        self.entregas = []
        self.mostrar_entrega = mostrar_entrega
        self.conectou = threading.Event()
        self.c = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION2,
            client_id=f"sensores-teste-{zona}-{uuid.uuid4().hex[:6]}",
        )
        self.c.on_connect = self._on_connect
        self.c.on_message = self._on_message
        self.ouvir = ouvir
        self.c.connect(host, porta, keepalive=15)
        self.c.loop_start()
        if not self.conectou.wait(5):
            sys.exit(f"Nao consegui conectar em {host}:{porta}. Os containers estao de pe?")

    def _on_connect(self, c, ud, flags, rc, props):
        if rc.is_failure:
            print(f"Conexao recusada: {rc}", flush=True)
            return
        if self.ouvir:
            c.subscribe(f"ack/{self.zona}/#", qos=1)
            c.subscribe(f"entrega/{self.zona}/#", qos=1)
        self.conectou.set()

    def _on_message(self, c, ud, msg):
        try:
            corpo = json.loads(msg.payload.decode())
        except ValueError:
            corpo = msg.payload
        if msg.topic.startswith("ack/"):
            st = corpo.get("status", "?") if isinstance(corpo, dict) else "?"
            self.acks[st] += 1
            print(f"   <- ACK {st:<9} {corpo.get('event_id')} motivo={corpo.get('reason')}", flush=True)
        elif self.mostrar_entrega and isinstance(corpo, dict):
            self.entregas.append(corpo.get("event_id"))
            print(f"   <- ENTREGA [{corpo.get('status')}] {corpo.get('event_id')}", flush=True)

    # --- envio
    def enviar(self, topico, corpo, rotulo=""):
        payload = corpo if isinstance(corpo, (bytes, str)) else json.dumps(corpo, ensure_ascii=False)
        info = self.c.publish(topico, payload, qos=1)
        info.wait_for_publish(timeout=5)
        if isinstance(corpo, dict):
            ident = f"{corpo.get('event_id')} [{corpo.get('status')}] {corpo.get('metric_type')}={corpo.get('value')}"
        else:
            ident = str(corpo)[:60]
        print(f"-> {topico}  {rotulo}{ident}", flush=True)

    def enviar_evento(self, ev, rotulo=""):
        self.enviar(self.gen.topico(ev), ev, rotulo)

    def esperar(self, segundos):
        time.sleep(segundos)

    def fechar(self):
        self.c.disconnect()
        self.c.loop_stop()


# ---------------------------------------------------------------- cenarios
def cenario_normal(s, n, intervalo):
    print(f"\n== normal: {n} eventos NORMAL ==")
    for _ in range(n):
        s.enviar_evento(s.gen.evento("NORMAL"))
        time.sleep(intervalo)


def cenario_misto(s, n, intervalo):
    print(f"\n== misto: {n} eventos (60% NORMAL, 25% WARNING, 15% CRITICAL_ALERT) ==")
    pesos = ["NORMAL"] * 6 + ["WARNING"] * 3 + ["CRITICAL_ALERT"] * 1
    for _ in range(n):
        s.enviar_evento(s.gen.evento(random.choice(pesos)))
        time.sleep(intervalo)


def cenario_critico(s, n, intervalo):
    print(f"\n== critico: {n} CRITICAL_ALERT em city/{s.zona}/alerts/critical ==")
    for _ in range(n):
        s.enviar_evento(s.gen.evento("CRITICAL_ALERT", metrica="river_level_cm"))
        time.sleep(intervalo)


def cenario_duplicado(s, n, intervalo):
    print(f"\n== duplicado: {n} eventos, cada um enviado 2x ==")
    for _ in range(n):
        ev = s.gen.evento("NORMAL")
        s.enviar_evento(ev, "(1a vez) ")
        s.enviar_evento(ev, "(repetido) ")
        time.sleep(intervalo)


def cenario_invalido(s, n, intervalo):
    print("\n== invalido: cada mensagem deve ser rejeitada ==")
    g, t = s.gen, f"city/{s.zona}/telemetry/river_level_cm"

    s.enviar(t, b"{isto nao e json", "(JSON quebrado: sem ACK, so conta 'invalidas') ")

    sem_value = g.evento("NORMAL", metrica="river_level_cm")
    del sem_value["value"]
    s.enviar(t, sem_value, "(sem 'value') ")

    s.enviar(t, g.evento("INVENTADO", metrica="river_level_cm"), "(status desconhecido) ")
    s.enviar(t, g.evento("NORMAL", metrica="river_level_cm", value="alto"), "(value nao numerico) ")
    s.enviar(t, g.evento("NORMAL", metrica="river_level_cm", value=True), "(value booleano) ")
    s.enviar(t, g.evento("NORMAL", metrica="river_level_cm", timestamp=""), "(timestamp vazio) ")
    s.enviar(t, g.evento("NORMAL", metrica="x/../../alerts"), "(metric_type com '/') ")
    s.enviar(t, g.evento("NORMAL", metrica="river_level_cm", zone_id="zona+norte"), "(zone_id com '+') ")
    s.enviar(t, g.evento("NORMAL", metrica="river_level_cm", sensor_id="a/b"),
             "(sensor_id com '/': sem ACK) ")
    s.enviar(t, ["lista", "em vez de objeto"], "(nao e objeto) ")


def cenario_rajada(s, n, intervalo):
    print(f"\n== rajada: {n} eventos sem pausa (mix para exercitar descarte da fila) ==")
    pesos = ["NORMAL"] * 8 + ["WARNING"] + ["CRITICAL_ALERT"]
    for _ in range(n):
        s.enviar_evento(s.gen.evento(random.choice(pesos)))


def cenario_status(s, n, intervalo):
    print("\n== status: mensagens de status do sensor (o G2 so imprime, nao entrega) ==")
    sensor = f"sensor-rio-{s.zona}-1"
    topico = f"city/{s.zona}/sensors/{sensor}/status"
    s.enviar(topico, {"sensor_id": sensor, "state": "ONLINE", "battery": 87}, "(status ok) ")
    s.enviar(topico, b"{quebrado", "(status invalido) ")


CENARIOS = {
    "normal": cenario_normal,
    "misto": cenario_misto,
    "critico": cenario_critico,
    "duplicado": cenario_duplicado,
    #~"invalido": cenario_invalido,
    "rajada": cenario_rajada,
    "status": cenario_status,
}


# ---------------------------------------------------------------- main
def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--zona", choices=ZONAS, default="norte")
    ap.add_argument("--cenario", choices=[*CENARIOS, "todos"], default="misto")
    ap.add_argument("--n", type=int, default=8, help="quantidade de eventos (onde se aplica)")
    ap.add_argument("--intervalo", type=float, default=0.2, help="pausa entre envios, em segundos")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--porta", type=int, help="padrao: porta do proxy da zona (1883/1884/1885)")
    ap.add_argument("--espera", type=float, default=8, help="segundos escutando ACKs/entregas no fim")
    ap.add_argument("--sem-ouvir", action="store_true", help="so publica, sem escutar ack/ e entrega/")
    args = ap.parse_args()

    porta = args.porta or ZONAS[args.zona][1]
    print(f"Sensores simulados da zona {args.zona} -> {args.host}:{porta}", flush=True)
    s = Simulador(args.host, porta, args.zona, ouvir=not args.sem_ouvir)

    try:
        nomes = list(CENARIOS) if args.cenario == "todos" else [args.cenario]
        for nome in nomes:
            CENARIOS[nome](s, args.n, args.intervalo)
            if args.cenario == "todos":
                s.esperar(2)
        if not args.sem_ouvir:
            print(f"\nAguardando {args.espera:.0f}s por ACKs e entregas...", flush=True)
            s.esperar(args.espera)
    finally:
        s.fechar()

    print("\n== Resumo ==")
    print(f"eventos gerados: {s.gen.seq}")
    if not args.sem_ouvir:
        print(f"ACKs recebidos: {dict(s.acks)}")
        print(f"republicados em entrega/: {len(s.entregas)}")


if __name__ == "__main__":
    main()