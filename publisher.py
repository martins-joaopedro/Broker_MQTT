import json
import os
import random
import time

import paho.mqtt.client as mqtt

# EXTERNO=1 -> roda fora do Docker, falando com as portas publicadas no seu computador
EXTERNO = os.getenv("EXTERNO") == "1"

PORTAS_EXTERNAS = {"norte": 1883, "sul": 1884, "centro": 1885}
ZONE_IDS = {"norte": "zona-norte-jf", "sul": "zona-sul-jf", "centro": "zona-centro-jf"}
ZONAS = list(ZONE_IDS)


def endereco(zona):
    if EXTERNO:
        return "localhost", PORTAS_EXTERNAS[zona]
    return f"mosquitto-{zona}", 1883


QTD = int(os.getenv("QTD", 49))   # quantidade de eventos normais
RUN = 1796079602            # pra testar
#RUN = int(time.time())     # evita ids repetidos entre execucoes


def evento(i, zona, status="NORMAL"):
    return {
        "event_id": f"evt-{RUN}-{i}",
        "sensor_id": f"sensor-rio-{zona}",
        "zone_id": ZONE_IDS[zona],
        "metric_type": "river_level_cm",
        "value": 100.0 + i,
        "unit": "cm",
        "timestamp": int(time.time() * 1000),
        "status": status,
        "vector_clock": {f"fog_node_{zona}": i},
    }


def conectar(zona):
    host, porta = endereco(zona)
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    while True:
        try:
            client.connect(host, porta)
            client.loop_start()
            print(f"Conectado ao broker {zona}: {host}:{porta}", flush=True)
            return client
        except OSError:
            print(f"Falha ao conectar em {host}:{porta}", flush=True)
            time.sleep(1)


clientes = {zona: conectar(zona) for zona in ZONAS}


def publicar(zona, topico, payload):
    info = clientes[zona].publish(topico, payload, qos=1)
    info.wait_for_publish(timeout=5)


def topico_de(ev):
    """Tópicos do README: alerta crítico em alerts/critical, o resto em telemetry/{metric_type}."""
    if ev["status"] == "CRITICAL_ALERT":
        return f"city/{ev['zone_id']}/alerts/critical"
    return f"city/{ev['zone_id']}/telemetry/{ev['metric_type']}"


def pub(ev, zona):
    print(f"Enviando {ev['event_id']} [{ev['status']}] para {zona}", flush=True)
    publicar(zona, topico_de(ev), json.dumps(ev))
    return zona


# 1) Eventos normais (a cada 10o e WARNING), cada um para um broker sorteado
destino = {}  # lembra para qual broker cada evento foi
for i in range(1, QTD + 1):
    zona = random.choice(ZONAS)
    status = "WARNING" if i % 10 == 0 else "NORMAL"
    destino[i] = pub(evento(i, zona, status), zona)

# 2) Critico com id novo, para um broker que ja tem fila (deve furar a fila)
z = destino[1]
pub(evento(1000, z, "CRITICAL_ALERT"), z)

# 3) Duplicado: mesmo id, MESMO broker (a deduplicacao e por instancia)
pub(evento(1, destino[1]), destino[1])

# 4) Invalidos: texto solto e JSON com campos faltando (no tópico de telemetria da zona do broker)
topico_invalido = f"city/{ZONE_IDS[destino[1]]}/telemetry/river_level_cm"
print("Enviando INVALIDO (texto solto)", flush=True)
publicar(destino[1], topico_invalido, "lixo{")
print("Enviando INVALIDO (campos faltando)", flush=True)
publicar(destino[1], topico_invalido, json.dumps({"event_id": "x", "invalid": True}))

for client in clientes.values():
    client.loop_stop()
    client.disconnect()

print("Sensores finalizaram", flush=True)