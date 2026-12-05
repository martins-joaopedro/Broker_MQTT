import json
import signal
import threading

import paho.mqtt.client as mqtt

from event_queue import EventQueue
from events import evento_valido
from metrics import Metrics
from topics import topico_de_entrega


class Broker:
    """Serviço ponte do G2: assina o Mosquitto, valida, deduplica, prioriza e republica."""

    def __init__(self, cfg):
        self.cfg = cfg
        self.metrics = Metrics()
        self.fila = EventQueue(cfg.max_fila, cfg.max_vistos, self.metrics)
        self._parar = threading.Event()

        # client_id fixo + clean_session=False: o Mosquitto guarda o que chegar enquanto estivermos fora
        self.client = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION2,
            client_id=cfg.node_id,
            clean_session=False,
        )
        self.client.on_connect = self._on_connect
        self.client.on_message = self._on_message
        self.client.reconnect_delay_set(1, 30)

    # ---------- MQTT ----------
    def _on_connect(self, client, userdata, flags, reason_code, properties):
        if reason_code.is_failure:
            print("Falha na conexão MQTT:", reason_code, flush=True)
            return
        print(f"{self.cfg.node_id} conectado. Assinando {self.cfg.sub_topics}", flush=True)
        client.subscribe([(t, 1) for t in self.cfg.sub_topics])

    def _on_message(self, client, userdata, msg):
        if self._parar.is_set():
            return

        self.metrics.inc("recebidas")

        try:
            evento = json.loads(msg.payload)
            if not evento_valido(evento):
                raise ValueError("campos ou valores inválidos")
        except (ValueError, TypeError):  # JSONDecodeError e UnicodeDecodeError herdam de ValueError
            print("MENSAGEM INVALIDA:", msg.payload[:60], flush=True)
            self.metrics.inc("invalidas")
            return

        self.fila.add(evento)

    # ---------- Entrega ----------
    def _entregar(self):
        while True:
            evento = self.fila.get(timeout=0.5)
            if evento is None:
                if self.fila.esvaziada:
                    break
                continue

            self._publicar(evento)
            # Durante o shutdown o evento está setado, então não espera e esvazia rápido
            self._parar.wait(self.cfg.delivery_delay)

        print("Fila processada. Consumidor encerrado.", flush=True)

    def _publicar(self, evento):
        topico = topico_de_entrega(evento, self.cfg.delivery_prefix)
        try:
            info = self.client.publish(topico, json.dumps(evento), qos=1)
            info.wait_for_publish(timeout=5)
        except (OSError, RuntimeError) as erro:
            print("ERRO NA PUBLICAÇÃO:", erro, flush=True)
            self.metrics.inc("descartadas")
            return

        if info.is_published():
            print(f"ENTREGOU [{evento['status']}] {evento['event_id']}", flush=True)
            self.metrics.inc("entregues")
        else:
            print("FALHA NA ENTREGA:", evento["event_id"], flush=True)
            self.metrics.inc("descartadas")

    # ---------- Ciclo de vida ----------
    def _conectar(self) -> bool:
        while not self._parar.is_set():
            try:
                self.client.connect(self.cfg.mqtt_host, self.cfg.mqtt_port)
                return True
            except OSError:
                print("Aguardando Mosquitto...", flush=True)
                self._parar.wait(1)
        return False

    def _on_signal(self, signum, frame):
        if not self._parar.is_set():
            print("Iniciando desligamento gracioso...", flush=True)
            self._parar.set()

    def _encerrar(self, consumidora):
        print("Aguardando processamento da fila...", flush=True)
        self.fila.close()
        consumidora.join(timeout=self.cfg.shutdown_timeout)
        if consumidora.is_alive():
            print("Tempo limite atingido. Ainda há eventos pendentes.", flush=True)

        self.client.disconnect()
        self.client.loop_stop()
        print("Métricas finais:", {**self.metrics.snapshot(), "tamanho_fila": self.fila.size()}, flush=True)
        print(f"{self.cfg.node_id} encerrado.", flush=True)

    def run(self):
        signal.signal(signal.SIGTERM, self._on_signal)
        signal.signal(signal.SIGINT, self._on_signal)

        if not self._conectar():
            return

        consumidora = threading.Thread(target=self._entregar, name="entrega", daemon=True)
        consumidora.start()
        self.client.loop_start()

        try:
            self._parar.wait()
        finally:
            self._encerrar(consumidora)