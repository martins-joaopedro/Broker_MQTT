
import json
import time
import paho.mqtt.client as mqtt

BROKERS = [
    "mosquitto-norte",
    "mosquitto-sul",
    "mosquitto-centro"
]

CONSUMIDORES = ["G3", "G7"]

def on_connect(client, userdata, flags, reason_code, properties):
    client.subscribe("entrega/#", qos=1)
    print(
        f"{userdata} conectado e assinando entrega/#",
        flush=True
    )

def on_message(client, userdata, msg):
    try:
        ev = json.loads(msg.payload)
        print(
            f"{userdata} RECEBEU [{ev['status']}] "
            f"{ev['event_id']} pelo tópico {msg.topic}",
            flush=True
        )
    except (json.JSONDecodeError, KeyError):
        print(f"{userdata} recebeu mensagem inválida", flush=True)

def conectar(consumer, host):
    client = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2,
        client_id=f"{consumer}-{host}",
        userdata=consumer
    )

    client.on_connect = on_connect
    client.on_message = on_message

    while True:
        try:
            client.connect(host, 1883)
            client.loop_start()
            print(f"{consumer} conectado ao {host}", flush=True)
            return client
        except OSError:
            print(f"Falha na conexão de {consumer} com {host}", flush=True)
            time.sleep(1)

clientes = []

# Cada consumidor se conecta aos três brokers
for consumer in CONSUMIDORES:
    for host in BROKERS:
        clientes.append(conectar(consumer, host))

print("G3 e G7 estão consumindo mensagens.", flush=True)

try:
    while True:
        time.sleep(1)
except KeyboardInterrupt:
    for client in clientes:
        client.loop_stop()
        client.disconnect()
