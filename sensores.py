import json
import time

from mqtt_utils import conectar, criar_cliente

# zona do sensor -> Mosquitto da zona
ZONAS = {
    "zona-norte-jf": "mosquitto-norte",
    "zona-sul-jf": "mosquitto-sul",
    "zona-centro-jf": "mosquitto-centro",
}
ORDEM = list(ZONAS)


def zona_do_evento(i):
    return ORDEM[i % len(ORDEM)]          # evt-1 -> sul, evt-2 -> centro, evt-3 -> norte...


def evento(i, status="NORMAL"):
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

# Evento crítico com ID único: deve furar a fila do broker da zona
pub(evento(100, "CRITICAL_ALERT"))

# Reenvia evt-1: cai no MESMO broker do original, então o dedup descarta
pub(evento(1))

# Evento inválido: publicado cru, sem passar pelo pub() (não tem zone_id)
print("Enviando evento INVALIDO para mosquitto-sul", flush=True)
publicar("mosquitto-sul", "smartcity/zona-sul-jf/river_level_cm", "lixo{")

for c in clientes.values():
    c.loop_stop()
    c.disconnect()

print("Sensores finalizaram", flush=True)