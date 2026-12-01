import json
import signal
import threading
from collections import deque

import paho.mqtt.client as mqtt


BROKERS = (
    "mosquitto-norte",
    "mosquitto-sul",
    "mosquitto-centro",
)

CONSUMIDORES = ("G3", "G7")

# entrega/# recebe eventos processados pelo G2.
# regional/# recebe alertas encaminhados pelas bridges entre regiões.
TOPICOS = (("entrega/#", 1), ("regional/#", 1))
MAX_EVENTOS_VISTOS = 10000
parar = threading.Event()


class ContextoConsumidor:
    """Estado de deduplicação independente para cada consumidor."""

    def __init__(self, nome):
        self.nome = nome
        self.lock = threading.Lock()
        self.ids_vistos = set()
        self.ordem_ids = deque()

    def primeira_entrega(self, event_id):
        if not event_id:
            return True

        with self.lock:
            if event_id in self.ids_vistos:
                return False

            self.ids_vistos.add(event_id)
            self.ordem_ids.append(event_id)

            while len(self.ordem_ids) > MAX_EVENTOS_VISTOS:
                antigo = self.ordem_ids.popleft()
                self.ids_vistos.discard(antigo)

            return True


def on_connect(client, userdata, flags, reason_code, properties):
    if reason_code.is_failure:
        print(f"{userdata.nome}: falha na conexão MQTT: {reason_code}", flush=True)
        return

    for topico, qos in TOPICOS:
        resultado, _mid = client.subscribe(topico, qos=qos)
        if resultado != mqtt.MQTT_ERR_SUCCESS:
            print(f"{userdata.nome}: falha ao assinar {topico}: {resultado}", flush=True)

    print(f"{userdata.nome} conectado e assinando entrega/# e regional/#", flush=True)


def on_message(client, userdata, msg):
    try:
        evento = json.loads(msg.payload.decode("utf-8"))
        if not isinstance(evento, dict):
            raise ValueError("o payload não é um objeto JSON")

        event_id = evento.get("event_id")
        status = evento.get("status")

        if not userdata.primeira_entrega(event_id):
            print(f"{userdata.nome}: duplicata ignorada ({event_id})", flush=True)
            return

        print(
            f"{userdata.nome} RECEBEU [{status}] "
            f"{event_id or 'sem event_id'} pelo tópico {msg.topic}",
            flush=True,
        )
    except (ValueError, UnicodeDecodeError):
        print(f"{userdata.nome} recebeu mensagem inválida em {msg.topic}", flush=True)


def conectar(contexto, host):
    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id=f"{contexto.nome}-{host}",
        userdata=contexto,
        protocol=mqtt.MQTTv311,
    )
    client.on_connect = on_connect
    client.on_message = on_message
    client.reconnect_delay_set(min_delay=1, max_delay=30)

    while not parar.is_set():
        try:
            client.connect(host, 1883, keepalive=30)
            client.loop_start()
            print(f"{contexto.nome}: conexão iniciada com {host}", flush=True)
            return client
        except (OSError, mqtt.MQTTException) as erro:
            print(f"Falha na conexão de {contexto.nome} com {host}: {erro}", flush=True)
            parar.wait(1)

    return None


def encerrar(clientes):
    for client in clientes:
        try:
            client.disconnect()
            client.loop_stop()
        except (OSError, mqtt.MQTTException) as erro:
            print(f"Erro ao encerrar cliente MQTT: {erro}", flush=True)


def solicitar_parada(signum, frame):
    if not parar.is_set():
        print("Encerrando consumidores...", flush=True)
        parar.set()


def main():
    signal.signal(signal.SIGTERM, solicitar_parada)
    signal.signal(signal.SIGINT, solicitar_parada)
    clientes = []

    try:
        # Cada consumidor tem sua própria deduplicação: o recebimento pelo G3
        # não impede que o mesmo evento também seja entregue ao G7.
        for nome in CONSUMIDORES:
            contexto = ContextoConsumidor(nome)
            for host in BROKERS:
                if parar.is_set():
                    break
                client = conectar(contexto, host)
                if client is not None:
                    clientes.append(client)

        print("G3 e G7 estão consumindo mensagens.", flush=True)
        parar.wait()
    finally:
        encerrar(clientes)
        print("Consumidores encerrados.", flush=True)


if __name__ == "__main__":
    main()
