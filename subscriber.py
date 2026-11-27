import json, os, time
import paho.mqtt.client as mqtt

def on_connect(c, u, f, rc, p):
    c.subscribe("entrega/#", qos=1)
    print("Consumidor assinando entrega/#", flush=True)

def on_message(c, u, msg):
    ev = json.loads(msg.payload)
    print(f"RECEBI [{ev['status']}] {ev['event_id']}", flush=True)

c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
c.on_connect, c.on_message = on_connect, on_message

while True:
    try:
        c.connect(os.getenv("MQTT_HOST", "localhost"), 1883)
        break
    except OSError:
        time.sleep(1)
c.loop_forever()