"""Utilitários MQTT de resiliência (G2 - parte do T).

- Sessão persistente (clean_session=False + client_id fixo): o Mosquitto guarda
  as assinaturas e enfileira mensagens QoS 1 enquanto o cliente está fora.
- Reconexão automática com backoff (1s a 15s).
- Keep Alive curto (10s): o Mosquitto considera o cliente morto após ~15s
  (1,5 x keepalive) sem tráfego e publica o Last Will, se houver.
- Last Will + status retido por sensor: city/{zone}/sensors/{sensor}/status
"""
import json
import os
import time

import paho.mqtt.client as mqtt

KEEPALIVE = int(os.getenv("MQTT_KEEPALIVE", 10))


def criar_cliente(client_id, persistente=True, userdata=None):
    """Cria o cliente. Com persistente=True o client_id PRECISA ser fixo e único."""
    c = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2,
        client_id=client_id,
        clean_session=not persistente,
        userdata=userdata,
    )
    c.reconnect_delay_set(min_delay=1, max_delay=15)
    return c


def conectar(c, host, port=1883, keepalive=KEEPALIVE):
    """Tenta até conseguir na primeira vez. Depois, o loop do paho reconecta sozinho."""
    while True:
        try:
            c.connect(host, port, keepalive)
            return
        except OSError as e:
            print(f"Falha ao conectar em {host}:{port} ({e}); tentando de novo", flush=True)
            time.sleep(1)


def topico_status(zone_id, sensor_id):
    return f"city/{zone_id}/sensors/{sensor_id}/status"


def configurar_last_will(c, zone_id, sensor_id):
    """Chamar ANTES de connect(). Publicado pelo broker se o sensor sumir sem DISCONNECT."""
    payload = {
        "sensor_id": sensor_id,
        "zone_id": zone_id,
        "status": "OFFLINE",
        "origem": "last_will",
    }
    c.will_set(topico_status(zone_id, sensor_id), json.dumps(payload), qos=1, retain=True)


def publicar_status(c, zone_id, sensor_id, status="ONLINE"):
    """Chamar no on_connect (inclusive a cada reconexão). Sobrescreve o OFFLINE retido."""
    payload = {
        "sensor_id": sensor_id,
        "zone_id": zone_id,
        "status": status,
        "timestamp": int(time.time() * 1000),
    }
    c.publish(topico_status(zone_id, sensor_id), json.dumps(payload), qos=1, retain=True)