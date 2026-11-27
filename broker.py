import json, os, queue, threading, time, itertools
import paho.mqtt.client as mqtt

HOST = os.getenv("MQTT_HOST", "localhost")
PORT = int(os.getenv("MQTT_PORT", 1883))
DELAY = float(os.getenv("DELIVERY_DELAY", 0.5))  # simula entrega lenta para a fila acumular

PRIO = {"CRITICAL_ALERT": 0, "WARNING": 1, "NORMAL": 2}
CAMPOS = ["event_id", "sensor_id", "zone_id", "metric_type", "value", "unit", "timestamp", "status"]

fila = queue.PriorityQueue(maxsize=1000)  # thread-safe
ordem = itertools.count()                 # desempate FIFO entre prioridades iguais
vistos = set()                            # deduplicação (sem limite, por enquanto)

def on_connect(client, userdata, flags, reason_code, properties):
    print("Broker conectado, assinando smartcity/#", flush=True)
    client.subscribe("smartcity/#", qos=1)

def on_message(client, userdata, msg):
    try:
        ev = json.loads(msg.payload)
        assert all(c in ev for c in CAMPOS) and ev["status"] in PRIO
    except Exception:
        print("INVALIDO descartado:", msg.payload[:60], flush=True)
        return
    
    if ev["event_id"] in vistos:
        print("DUPLICADO descartado:", ev["event_id"], flush=True)
        return
    
    vistos.add(ev["event_id"])
    
    try:
        fila.put_nowait((PRIO[ev["status"]], next(ordem), ev))
    except queue.Full:
        print("FILA CHEIA, descartado:", ev["event_id"], flush=True)

# vai ser para os outros grupos
def entregar(client):
    while True:
        _, _, ev = fila.get()  # bloqueia até ter item; sai o mais prioritário
        topico = f"entrega/{ev['zone_id']}/{ev['metric_type']}"
        client.publish(topico, json.dumps(ev), qos=1)
        print(f"ENTREGUE [{ev['status']}] {ev['event_id']}", flush=True)
        time.sleep(DELAY)


client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
client.on_connect = on_connect
client.on_message = on_message

while True:  # espera o Mosquitto subir
    try:
        client.connect(HOST, PORT)
        break
    except OSError:
        time.sleep(1)

threading.Thread(target=entregar, args=(client,), daemon=True).start()
client.loop_forever()