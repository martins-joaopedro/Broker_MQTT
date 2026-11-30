
import json
import random
import time
import paho.mqtt.client as mqtt

BROKERS = [
    "mosquitto-norte",
    "mosquitto-sul",
    "mosquitto-centro"
]

def evento(i, status="NORMAL"):
    return {
        "event_id": f"evt-{i}",
        "sensor_id": "sensor-rio-01",
        "zone_id": "zona-sul-jf",
        "metric_type": "river_level_cm",
        "value": 100.0 + i,
        "unit": "cm",
        "timestamp": int(time.time() * 1000),
        "status": status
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

# Mantém uma conexão com cada broker
clientes = {
    host: conectar(host)
    for host in BROKERS
}

def pub(ev):
    # Sorteia um broker para esta mensagem
    host = random.choice(BROKERS)
    client = clientes[host]

    topico = f"smartcity/{ev['zone_id']}/{ev['metric_type']}"

    print(f"Enviando {ev['event_id']} para {host}", flush=True)

    info = client.publish(
        topico,
        json.dumps(ev),
        qos=1
    )

    info.wait_for_publish(timeout=5)

# Publica eventos normais
for i in range(1, 50):
    pub(evento(i))

# Evento crítico com ID único
pub(evento(100, "CRITICAL_ALERT"))

# Reenvia evt-1 para testar deduplicação
pub(evento(1))

# Evento inválido
pub({
    "payload": "lixo{",
    "invalid": True
})

# Encerra as conexões
for client in clientes.values():
    client.loop_stop()
    client.disconnect()

print("Sensores finalizaram", flush=True)
