import json
import signal
import threading
import time

import paho.mqtt.client as mqtt

BROKERS = [
    "mosquitto-norte",
    "mosquitto-sul",
    "mosquitto-centro",
]

CONSUMIDORES = ["G3", "G7"]

parar = threading.Event()


def on_connect(client, userdata, flags, reason_code, properties):
    client.subscribe("entrega/#", qos=1)
    print(f"{userdata} conectado e assinando entrega/#", flush=True)


def on_message(client, userdata, msg):
    try:
        ev = json.loads(msg.payload)
        print(
            f"{userdata} RECEBEU [{ev['status']}] "
            f"{ev['event_id']} pelo topico {msg.topic}",
            flush=True,
        )
    except (ValueError, KeyError):
        print(f"{userdata} recebeu mensagem invalida", flush=True)


def conectar(consumer, host):
    client = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2,
        client_id=f"{consumer}-{host}",
        userdata=consumer,
    )
    client.on_connect = on_connect
    client.on_message = on_message

    while not parar.is_set():
        try:
            client.connect(host, 1883)
            client.loop_start()
            print(f"{consumer} conectado ao {host}", flush=True)
            return client
        except OSError:
            print(f"Falha na conexao de {consumer} com {host}", flush=True)
            time.sleep(1)
    return None


# Docker envia SIGTERM ao parar o contêiner
signal.signal(signal.SIGTERM, lambda *_: parar.set())
signal.signal(signal.SIGINT, lambda *_: parar.set())

# Cada consumidor se conecta aos três brokers
clientes = []
for consumer in CONSUMIDORES:
    for host in BROKERS:
        c = conectar(consumer, host)
        if c:
            clientes.append(c)

print("G3 e G7 estao consumindo mensagens.", flush=True)

parar.wait()

for client in clientes:
    client.loop_stop()
    client.disconnect()