
#!/usr/bin/env python3
"""Simulador de sensores para testar o G2 e o failover MQTT."""

import argparse
import json
import random
import sys
import threading
import time
import uuid
from collections import Counter

import paho.mqtt.client as mqtt


# Zona curta -> (zone_id, porta MQTT do HAProxy)
ZONAS = {
    "norte": ("zona-norte-jf", 1883),
    "sul": ("zona-sul-jf", 1883),
    "centro": ("zona-centro-jf", 1883),
}

METRICAS = {
    "river_level_cm": ("cm", 250, 400, (80, 220)),
    "rainfall_mm": ("mm", 30, 80, (0, 25)),
    "temperature_c": ("C", 35, 42, (18, 32)),
    "air_quality_pm25": ("ug/m3", 55, 150, (5, 45)),
}


# ---------------------------------------------------------------------
# Geração dos eventos
class Gerador:
    def __init__(self, zona):
        self.zona = zona
        self.zone_id = ZONAS[zona][0]
        self.seq = 0
        self.rodada = uuid.uuid4().hex[:6]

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

        evento = {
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

        evento.update(extra)
        return evento

    def topico(self, evento):
        if evento.get("status") == "CRITICAL_ALERT":
            return f"city/{self.zona}/alerts/critical"

        return (
            f"city/{self.zona}/telemetry/"
            f"{evento.get('metric_type', 'desconhecido')}"
        )


# ---------------------------------------------------------------------
# Cliente MQTT
class Simulador:
    def __init__(self, host, porta, zona, ouvir=True, mostrar_entrega=True):
        self.zona = zona
        self.zone_id = ZONAS[zona][0]
        self.gen = Gerador(zona)

        self.acks = Counter()
        self.entregas = []
        self.mostrar_entrega = mostrar_entrega
        self.ouvir = ouvir

        self.conectou = threading.Event()
        self.conectado = threading.Event()

        # Eventos aguardando confirmação MQTT.
        # O dicionário mantém a ordem de inserção.
        self.pendentes = {}
        self.em_envio = {}
        self.lock = threading.Lock()

        # ID estável: permite reutilizar a sessão no mesmo broker.
        # Execute apenas um simulador por zona com esse ID.
        self.c = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION2,
            client_id=f"sensores-teste-{zona}",
            clean_session=False,
        )

        # Reconexão automática com intervalo progressivo.
        self.c.reconnect_delay_set(
            min_delay=1,
            max_delay=10,
        )

        self.c.on_connect = self._on_connect
        self.c.on_disconnect = self._on_disconnect
        self.c.on_message = self._on_message
        self.c.on_publish = self._on_publish

        # Conexão assíncrona: permite iniciar mesmo se o proxy
        # estiver temporariamente indisponível.
        self.c.connect_async(host, porta, keepalive=15)
        self.c.loop_start()

        if not self.conectou.wait(5):
            print(
                f"[MQTT] Ainda tentando conectar em {host}:{porta}",
                flush=True,
            )

    # -------------------------------------------------------------
    # Conexão e reconexão
    def _on_connect(self, c, ud, flags, rc, props):
        if rc.is_failure:
            print(f"[MQTT] Conexão recusada: {rc}", flush=True)
            return

        print(
            f"[MQTT] Conectado ao broker. "
            f"Sessão anterior: {flags.session_present}",
            flush=True,
        )

        self.conectado.set()
        self.conectou.set()

        if self.ouvir:
            topicos = [
                (f"ack/{self.zone_id}/#", 1),
                (f"entrega/{self.zone_id}/#", 1),
            ]

            resultado, _mid = c.subscribe(topicos)

            if resultado == mqtt.MQTT_ERR_SUCCESS:
                print(
                    f"[MQTT] Inscrições restauradas: {topicos}",
                    flush=True,
                )
            else:
                print(
                    f"[MQTT] Falha ao restaurar inscrições: {resultado}",
                    flush=True,
                )

        # Reenvia eventos que ainda não receberam PUBACK.
        self._publicar_pendentes()

    def _on_disconnect(self, c, ud, flags, rc, props):
        self.conectado.clear()

        # Os eventos continuam na fila. Apenas liberamos
        # os registros de envio para permitir nova tentativa.
        with self.lock:
            self.em_envio.clear()

        print(
            f"[MQTT] Conexão perdida. Código: {rc}. "
            "Paho tentará reconectar.",
            flush=True,
        )

    # -------------------------------------------------------------
    # Confirmação de publicação QoS 1
    def _on_publish(self, c, ud, mid, rc, props):
        with self.lock:
            chave = self.em_envio.pop(mid, None)

            if chave is not None:
                self.pendentes.pop(chave, None)

        if chave is not None:
            print(
                f"[MQTT] Publicação confirmada pelo broker: {chave}",
                flush=True,
            )

    # -------------------------------------------------------------
    # Recebimento de ACKs e entregas
    def _on_message(self, c, ud, msg):
        try:
            corpo = json.loads(msg.payload.decode())
        except (ValueError, UnicodeDecodeError):
            corpo = msg.payload

        if msg.topic.startswith("ack/"):
            status = (
                corpo.get("status", "?")
                if isinstance(corpo, dict)
                else "?"
            )

            self.acks[status] += 1

            print(
                f"<- ACK {status:<9} "
                f"{corpo.get('event_id')} "
                f"motivo={corpo.get('reason')}",
                flush=True,
            )

        elif self.mostrar_entrega and isinstance(corpo, dict):
            self.entregas.append(corpo.get("event_id"))

            print(
                f"<- ENTREGA [{corpo.get('status')}] "
                f"{corpo.get('event_id')}",
                flush=True,
            )

    # -------------------------------------------------------------
    # Fila local e publicação
    def enviar(self, topico, corpo, rotulo=""):
        if isinstance(corpo, (bytes, str)):
            payload = corpo
        else:
            payload = json.dumps(corpo, ensure_ascii=False)

        # Cada tentativa de envio recebe uma chave interna própria.
        # Assim, o cenário duplicado pode enviar o mesmo event_id
        # duas vezes sem sobrescrever os registros da fila.
        chave = uuid.uuid4().hex

        with self.lock:
            self.pendentes[chave] = (topico, payload)

        if isinstance(corpo, dict):
            identificacao = (
                f"{corpo.get('event_id')} "
                f"[{corpo.get('status')}] "
                f"{corpo.get('metric_type')}={corpo.get('value')}"
            )
        else:
            identificacao = str(corpo)[:60]

        print(
            f"-> {topico} {rotulo}{identificacao}",
            flush=True,
        )

        self._publicar_pendentes()

    def _publicar_pendentes(self):
        if not self.conectado.is_set():
            return

        with self.lock:
            for chave, (topico, payload) in list(self.pendentes.items()):

                # Evita publicar repetidamente enquanto aguarda PUBACK.
                if chave in self.em_envio.values():
                    continue

                info = self.c.publish(
                    topico,
                    payload,
                    qos=1,
                )

                if info.rc != mqtt.MQTT_ERR_SUCCESS:
                    print(
                        f"[MQTT] Falha ao publicar {chave}: "
                        f"código {info.rc}",
                        flush=True,
                    )
                    break

                self.em_envio[info.mid] = chave

    def enviar_evento(self, evento, rotulo=""):
        self.enviar(
            self.gen.topico(evento),
            evento,
            rotulo,
        )

    def esperar(self, segundos):
        time.sleep(segundos)

    def fechar(self):
        self.c.disconnect()
        self.c.loop_stop()


# ---------------------------------------------------------------------
# Cenários
def cenario_normal(s, n, intervalo):
    print(f"\n== normal: {n} eventos NORMAL ==")

    for _ in range(n):
        s.enviar_evento(s.gen.evento("NORMAL"))
        time.sleep(intervalo)


def cenario_misto(s, n, intervalo):
    print(f"\n== misto: {n} eventos ==")

    pesos = (
        ["NORMAL"] * 6
        + ["WARNING"] * 3
        + ["CRITICAL_ALERT"]
    )

    for _ in range(n):
        s.enviar_evento(s.gen.evento(random.choice(pesos)))
        time.sleep(intervalo)


def cenario_critico(s, n, intervalo):
    print(f"\n== critico: {n} CRITICAL_ALERT ==")

    for _ in range(n):
        evento = s.gen.evento(
            "CRITICAL_ALERT",
            metrica="river_level_cm",
        )

        s.enviar_evento(evento)
        time.sleep(intervalo)


def cenario_duplicado(s, n, intervalo):
    print(f"\n== duplicado: {n} eventos enviados 2x ==")

    for _ in range(n):
        evento = s.gen.evento("NORMAL")

        s.enviar_evento(evento, "(1a vez) ")
        s.enviar_evento(evento, "(repetido) ")

        time.sleep(intervalo)


def cenario_invalido(s, n, intervalo):
    print("\n== invalido ==")

    g = s.gen
    topico = f"city/{s.zona}/telemetry/river_level_cm"

    s.enviar(
        topico,
        b"{isto nao e json",
        "(JSON quebrado) ",
    )

    evento = g.evento("NORMAL", metrica="river_level_cm")
    del evento["value"]
    s.enviar(topico, evento, "(sem value) ")

    s.enviar(
        topico,
        g.evento("INVENTADO", metrica="river_level_cm"),
        "(status desconhecido) ",
    )

    s.enviar(
        topico,
        g.evento("NORMAL", metrica="river_level_cm", value="alto"),
        "(value nao numerico) ",
    )

    s.enviar(
        topico,
        g.evento("NORMAL", metrica="river_level_cm", value=True),
        "(value booleano) ",
    )

    s.enviar(
        topico,
        g.evento("NORMAL", metrica="river_level_cm", timestamp=""),
        "(timestamp vazio) ",
    )

    s.enviar(
        topico,
        g.evento("NORMAL", metrica="x/../../alerts"),
        "(metric_type com '/') ",
    )

    s.enviar(
        topico,
        g.evento("NORMAL", metrica="river_level_cm", zone_id="zona+norte"),
        "(zone_id com '+') ",
    )

    s.enviar(
        topico,
        g.evento("NORMAL", metrica="river_level_cm", sensor_id="a/b"),
        "(sensor_id com '/') ",
    )

    s.enviar(
        topico,
        ["lista", "em vez de objeto"],
        "(nao e objeto) ",
    )


def cenario_rajada(s, n, intervalo):
    print(f"\n== rajada: {n} eventos ==")

    pesos = ["NORMAL"] * 8 + ["WARNING", "CRITICAL_ALERT"]

    for _ in range(n):
        s.enviar_evento(s.gen.evento(random.choice(pesos)))


def cenario_status(s, n, intervalo):
    print("\n== status dos sensores ==")

    sensor = f"sensor-rio-{s.zona}-1"
    topico = f"city/{s.zona}/sensors/{sensor}/status"

    s.enviar(
        topico,
        {
            "sensor_id": sensor,
            "state": "ONLINE",
            "battery": 87,
        },
        "(status ok) ",
    )

    s.enviar(
        topico,
        b"{quebrado",
        "(status invalido) ",
    )


CENARIOS = {
    "normal": cenario_normal,
    "misto": cenario_misto,
    "critico": cenario_critico,
    "duplicado": cenario_duplicado,
    "invalido": cenario_invalido,
    "rajada": cenario_rajada,
    "status": cenario_status,
}


# ---------------------------------------------------------------------
# Execução
def main():
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )

    parser.add_argument("--zona", choices=ZONAS, default="norte")
    parser.add_argument(
        "--cenario",
        choices=[*CENARIOS, "todos"],
        default="misto",
    )
    parser.add_argument("--n", type=int, default=8)
    parser.add_argument("--intervalo", type=float, default=0.2)
    parser.add_argument(
        "--host",
        default="127.0.0.1",
        help="host do proxy (padrão: sul publicado em localhost:1883; "
        "para norte/centro, use o IP .20 da rede de zona)",
    )
    parser.add_argument("--porta", type=int)
    parser.add_argument("--espera", type=float, default=8)
    parser.add_argument("--sem-ouvir", action="store_true")

    args = parser.parse_args()

    porta = args.porta or ZONAS[args.zona][1]

    print(
        f"Sensores da zona {args.zona} -> {args.host}:{porta}",
        flush=True,
    )

    simulador = Simulador(
        args.host,
        porta,
        args.zona,
        ouvir=not args.sem_ouvir,
    )

    try:
        nomes = (
            list(CENARIOS)
            if args.cenario == "todos"
            else [args.cenario]
        )

        for nome in nomes:
            CENARIOS[nome](
                simulador,
                args.n,
                args.intervalo,
            )

            if args.cenario == "todos":
                simulador.esperar(2)

        if not args.sem_ouvir:
            print(
                f"\nAguardando {args.espera:.0f}s por ACKs e entregas...",
                flush=True,
            )
            simulador.esperar(args.espera)

    except KeyboardInterrupt:
        print("\nEncerrando simulador...", flush=True)

    finally:
        simulador.fechar()

    print("\n== Resumo ==")
    print(f"eventos gerados: {simulador.gen.seq}")

    if not args.sem_ouvir:
        print(f"ACKs recebidos: {dict(simulador.acks)}")
        print(f"republicados em entrega/: {len(simulador.entregas)}")

    print(
        f"eventos ainda pendentes na fila local: "
        f"{len(simulador.pendentes)}"
    )


if __name__ == "__main__":
    main()
