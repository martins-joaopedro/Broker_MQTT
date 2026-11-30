import json
import os
import random
import time

import paho.mqtt.client as mqtt

# Cada zona tem seu Mosquitto e seu "zone_id" no contrato
ZONAS = {
    "mosquitto-norte": "zona-norte-jf",
    "mosquitto-sul": "zona-sul-jf",
    "mosquitto-centro": "zona-centro-jf",
}
BROKERS = list(ZONAS)

QTD = int(os.getenv("QTD", 49))        # quantidade de eventos normais
RUN = int(time.time())                 # evita ids repetidos entre execuções


def evento(i, host, status="NORMAL"):
    return {
        "event_id": f"evt-{RUN}-{i}",
        "sensor_id": f"sensor-rio-{host.split('-')[1]}",
        "zone_id": ZONAS[host],
        "metric_type": "river_level_cm",
        "value": 100.0 + i,
        "unit": "cm",
        "timestamp": int(time.time() * 1000),
        "status": status,
        "vector_clock": {f"fog_node_{host.split('-')[1]}": i},
    }


def conectar(host):
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    while True:
        try:
            client.connect(host, 1883)
            client.loop_start()
            print(f"Conectado ao broker: {host}", flush=True)
            return client
        except OSError:
            print(f"Falha ao conectar em {host}", flush=True)
            time.sleep(1)


clientes = {host: conectar(host) for host in BROKERS}


def publicar(host, topico, payload):
    info = clientes[host].publish(topico, payload, qos=1)
    info.wait_for_publish(timeout=5)


def pub(ev, host=None):
    """Publica um evento. Sem 'host', sorteia o broker. Devolve o broker usado."""
    host = host or random.choice(BROKERS)
    topico = f"smartcity/{ev['zone_id']}/{ev['metric_type']}"
    print(f"Enviando {ev['event_id']} [{ev['status']}] para {host}", flush=True)
    publicar(host, topico, json.dumps(ev))
    return host


# 1) Eventos normais (a cada 10º é WARNING), cada um para um broker sorteado
destino = {}  # lembra para qual broker cada evento foi
for i in range(1, QTD + 1):
    host = random.choice(BROKERS)
    status = "WARNING" if i % 10 == 0 else "NORMAL"
    destino[i] = pub(evento(i, host, status), host)

# 2) Crítico com id novo, para um broker que já tem fila (deve furar a fila)
host_critico = destino[1]
pub(evento(1000, host_critico, "CRITICAL_ALERT"), host_critico)

# 3) Duplicado: mesmo id, MESMO broker (a deduplicação é por instância)
pub(evento(1, destino[1]), destino[1])

# 4) Inválidos: texto solto e JSON com campos faltando
topico_invalido = "smartcity/zona-sul-jf/river_level_cm"
print("Enviando INVALIDO (texto solto)", flush=True)
publicar(destino[1], topico_invalido, "lixo{")
print("Enviando INVALIDO (campos faltando)", flush=True)
publicar(destino[1], topico_invalido, json.dumps({"event_id": "x", "invalid": True}))

for client in clientes.values():
    client.loop_stop()
    client.disconnect()

print("Sensores finalizaram", flush=True)