"""Sensor de demonstração: fica publicando para exercitar Keep Alive e Last Will.

Matar com `docker kill sensor-vivo`  -> broker detecta a queda do socket e publica o Last Will.
Congelar com `docker pause sensor-vivo` -> broker detecta por Keep Alive (~15s) e publica o Last Will.
`docker unpause sensor-vivo` -> o cliente reconecta sozinho e volta a publicar ONLINE.
"""
import json
import os
import time

from mqtt_utils import conectar, configurar_last_will, criar_cliente, publicar_status

HOST = os.getenv("MQTT_HOST", "localhost")
ZONE_ID = os.getenv("ZONE_ID", "zona-sul-jf")
SENSOR_ID = os.getenv("SENSOR_ID", "sensor-rio-01")
INTERVALO = float(os.getenv("INTERVALO", 2))


def on_connect(client, userdata, flags, reason_code, properties):
    print(f"{SENSOR_ID} conectado ({reason_code}); publicando ONLINE", flush=True)
    publicar_status(client, ZONE_ID, SENSOR_ID, "ONLINE")


def on_disconnect(client, userdata, flags, reason_code, properties):
    print(f"{SENSOR_ID} desconectado ({reason_code}); reconectando...", flush=True)


# Sensor só publica: sessão limpa é suficiente. O Last Will é o que importa aqui.
c = criar_cliente(f"sensor-vivo-{SENSOR_ID}", persistente=False)
c.on_connect = on_connect
c.on_disconnect = on_disconnect
configurar_last_will(c, ZONE_ID, SENSOR_ID)
conectar(c, HOST)
c.loop_start()

i = 0
while True:
    i += 1
    ev = {
        "event_id": f"evt-vivo-{SENSOR_ID}-{int(time.time() * 1000)}",
        "sensor_id": SENSOR_ID,
        "zone_id": ZONE_ID,
        "metric_type": "river_level_cm",
        "value": 100.0 + (i % 50),
        "unit": "cm",
        "timestamp": int(time.time() * 1000),
        "status": "NORMAL",
    }
    c.publish(f"smartcity/{ZONE_ID}/river_level_cm", json.dumps(ev), qos=1)
    time.sleep(INTERVALO)