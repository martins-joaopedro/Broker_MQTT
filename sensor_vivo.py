"""Sensor de demonstração para exercitar Keep Alive e Last Will.

Testes no Docker:
    docker kill sensor-vivo   -> o broker publica o Last Will (OFFLINE).
    docker pause sensor-vivo  -> após ~15 s sem Keep Alive, publica OFFLINE.
    docker unpause sensor-vivo -> o cliente reconecta e publica ONLINE.

O Keep Alive padrão é 10 s; o broker normalmente detecta a ausência do cliente
após aproximadamente 1,5 vez esse intervalo.
"""

import json
import os
import signal
import threading
import time

import paho.mqtt.client as mqtt

from mqtt_utils import (
    conectar,
    configurar_last_will,
    criar_cliente,
    publicar_status,
)

HOST = os.getenv("MQTT_HOST", "localhost")
PORTA = int(os.getenv("MQTT_PORT", "1883"))
ZONE_ID = os.getenv("ZONE_ID", "zona-sul-jf")
SENSOR_ID = os.getenv("SENSOR_ID", "sensor-rio-01")
INTERVALO = float(os.getenv("INTERVALO", "2"))

parar = threading.Event()

if INTERVALO <= 0:
    raise ValueError("INTERVALO deve ser positivo")


def on_connect(client, userdata, flags, reason_code, properties):
    if reason_code.is_failure:
        print(f"Falha na conexão MQTT: {reason_code}", flush=True)
        return

    print(f"{SENSOR_ID} conectado ({reason_code}); publicando ONLINE", flush=True)
    info = publicar_status(client, ZONE_ID, SENSOR_ID, "ONLINE")
    if info.rc != mqtt.MQTT_ERR_SUCCESS:
        print(f"Falha ao publicar status ONLINE: {info.rc}", flush=True)


def on_disconnect(client, userdata, disconnect_flags, reason_code, properties):
    if not parar.is_set():
        print(
            f"{SENSOR_ID} desconectado ({reason_code}); Paho tentará reconectar",
            flush=True,
        )


def solicitar_parada(signum, frame):
    parar.set()


def main():
    signal.signal(signal.SIGTERM, solicitar_parada)
    signal.signal(signal.SIGINT, solicitar_parada)

    # Sessão limpa é suficiente: o Last Will é configurado antes do connect.
    cliente = criar_cliente(f"sensor-vivo-{SENSOR_ID}", persistente=False)
    cliente.on_connect = on_connect
    cliente.on_disconnect = on_disconnect
    configurar_last_will(cliente, ZONE_ID, SENSOR_ID)

    if not conectar(cliente, HOST, port=PORTA, stop_event=parar):
        return

    cliente.loop_start()
    indice = 0

    try:
        while not parar.is_set():
            indice += 1
            evento = {
                "event_id": f"evt-vivo-{SENSOR_ID}-{int(time.time() * 1000)}-{indice}",
                "sensor_id": SENSOR_ID,
                "zone_id": ZONE_ID,
                "metric_type": "river_level_cm",
                "value": 100.0 + (indice % 50),
                "unit": "cm",
                "timestamp": int(time.time() * 1000),
                "status": "NORMAL",
            }

            topico = f"city/{ZONE_ID}/telemetry/river_level_cm"
            info = cliente.publish(
                topico,
                json.dumps(evento, ensure_ascii=False),
                qos=1,
            )
            if info.rc != mqtt.MQTT_ERR_SUCCESS:
                print(f"Falha ao enfileirar telemetria: {info.rc}", flush=True)
            else:
                print(f"Publicado {evento['event_id']} em {topico}", flush=True)

            parar.wait(INTERVALO)

    finally:
        # Em encerramento gracioso, o Last Will não é disparado; publicamos
        # OFFLINE explicitamente. Em kill/pause, o broker usa o Last Will.
        if cliente.is_connected():
            info = publicar_status(cliente, ZONE_ID, SENSOR_ID, "OFFLINE")
            if info.rc == mqtt.MQTT_ERR_SUCCESS:
                info.wait_for_publish(timeout=3)

        cliente.disconnect()
        cliente.loop_stop()
        print(f"{SENSOR_ID} encerrado", flush=True)


if __name__ == "__main__":
    main()
