"""Utilitários compartilhados pelos clientes MQTT dos sensores.

O broker G2 possui ciclo de vida próprio em broker.py. Sensores podem usar
estas funções para sessão persistente, reconexão e Last Will.
"""

import json
import os
import threading
import time

import paho.mqtt.client as mqtt

KEEPALIVE = int(os.getenv("MQTT_KEEPALIVE", "10"))


def criar_cliente(client_id, persistente=True, userdata=None):
    """Cria cliente MQTT 3.1.1; client_id deve ser fixo e único por sensor."""
    if not client_id:
        raise ValueError("client_id não pode ser vazio")
    cliente = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id=client_id,
        clean_session=not persistente,
        userdata=userdata,
        protocol=mqtt.MQTTv311,
    )
    cliente.reconnect_delay_set(min_delay=1, max_delay=15)
    return cliente


def conectar(cliente, host, port=1883, keepalive=KEEPALIVE, stop_event=None):
    """Repete a conexão inicial até conectar ou até stop_event ser acionado."""
    parar = stop_event or threading.Event()
    while not parar.is_set():
        try:
            cliente.connect(host, port, keepalive)
            return True
        except OSError as erro:
            print(f"Falha ao conectar em {host}:{port} ({erro}); tentando novamente", flush=True)
            parar.wait(1)
    return False


def topico_status(zone_id, sensor_id):
    return f"city/{zone_id}/sensors/{sensor_id}/status"


def configurar_last_will(cliente, zone_id, sensor_id):
    """Configura OFFLINE retido; deve ser chamado antes de connect()."""
    payload = {
        "sensor_id": sensor_id,
        "zone_id": zone_id,
        "status": "OFFLINE",
        "origem": "last_will",
        "timestamp": int(time.time() * 1000),
    }
    cliente.will_set(
        topico_status(zone_id, sensor_id),
        json.dumps(payload, ensure_ascii=False),
        qos=1,
        retain=True,
    )


def publicar_status(cliente, zone_id, sensor_id, status="ONLINE"):
    """Publica status retido; chame no on_connect para cobrir reconexões."""
    if status not in ("ONLINE", "OFFLINE"):
        raise ValueError("status deve ser ONLINE ou OFFLINE")
    payload = {
        "sensor_id": sensor_id,
        "zone_id": zone_id,
        "status": status,
        "timestamp": int(time.time() * 1000),
    }
    return cliente.publish(
        topico_status(zone_id, sensor_id),
        json.dumps(payload, ensure_ascii=False),
        qos=1,
        retain=True,
    )
