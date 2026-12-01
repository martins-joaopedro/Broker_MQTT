import json
import os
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
        "event_id": f"evt-{i}",
        "sensor_id": f"sensor-rio-{i % len(ORDEM):02d}",
        "zone_id": zona_do_evento(i),
        "metric_type": "river_level_cm",
        "value": 100.0 + i,
        "unit": "cm",
        "timestamp": int(time.time() * 1000),
        "status": status,
    }


def conectar_host(host):
    # Sensor só publica: sessão limpa basta. Keep Alive vem do mqtt_utils.
    c = criar_cliente(f"sensores-{host}", persistente=False)
    conectar(c, host)
    c.loop_start()
    print(f"Conectado ao broker: {host}", flush=True)
    return c


clientes = {host: conectar_host(host) for host in ZONAS.values()}


def publicar(host, topico, payload):
    info = clientes[host].publish(topico, payload, qos=1)
    info.wait_for_publish(timeout=5)


def pub(ev):
    host = ZONAS[ev["zone_id"]]            # sempre o broker da zona do evento
    print(f"Enviando {ev['event_id']} [{ev['status']}] para {host}", flush=True)
    publicar(host, f"smartcity/{ev['zone_id']}/{ev['metric_type']}", json.dumps(ev))


# Eventos normais (espalhados pelas três zonas)
for i in range(1, 50):
    pub(evento(i))

# 2) Critico com id novo, para um broker que ja tem fila (deve furar a fila)
z = destino[1]  # deve furar a fila do broker da zona
pub(evento(1000, z, "CRITICAL_ALERT"), z)

# 3) Duplicado: mesmo id, MESMO broker (a deduplicacao e por instancia)
pub(evento(1, destino[1]), destino[1])

# 4) Invalidos: texto solto e JSON com campos faltando
topico_invalido = "smartcity/zona-sul-jf/river_level_cm"
print("Enviando INVALIDO (texto solto)", flush=True)
publicar(destino[1], topico_invalido, "lixo{")
print("Enviando INVALIDO (campos faltando)", flush=True)
publicar(destino[1], topico_invalido, json.dumps({"event_id": "x", "invalid": True}))

for client in clientes.values():
    client.loop_stop()
    client.disconnect()

print("Sensores finalizaram", flush=True)