import json
import signal
import threading
import time

import paho.mqtt.client as mqtt

from event_queue import EventQueue
from events import evento_valido
from health import start_health_server
from metrics import Metrics
from registry_client import RegistryClient


def _log(msg):
    print(msg, flush=True)


class Broker:
    """Serviço ponte do G2: assina o Mosquitto, valida, deduplica, prioriza e republica."""

    def __init__(self, cfg):
        self.cfg = cfg
        self.metrics = Metrics()
        self.fila = EventQueue(cfg.max_fila, cfg.max_vistos, self.metrics)
        self._parar = threading.Event()
        self.health = None

        # Registro no G1: anuncia o endereço do MOSQUITTO (é nele que os consumidores se conectam)
        self.registry = None
        if cfg.registry_url:
            self.registry = RegistryClient(
                base_url=cfg.registry_url,
                service_id=cfg.node_id,
                service_name="message-broker",
                zone_id=cfg.zone_id,
                ip_address=cfg.advertise_host or cfg.mqtt_host,
                port=cfg.advertise_port,
                ttl_seconds=cfg.registry_ttl,
                log=_log,
            )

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
        for topico in self.cfg.sub_topics:
            print(f"{self.cfg.node_id} conectado. Assinando {topico}", flush=True)
            client.subscribe(topico, qos=1)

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
    def _dormir(self, segundos):
        if self._parar.is_set():       # no shutdown, Event.wait() voltaria na hora e viraria laço quente
            time.sleep(min(segundos, 0.2))
        else:
            self._parar.wait(segundos)

    def _entregar(self):
        espera = self.cfg.retry_min
        while True:
            evento = self.fila.get(timeout=0.5)
            if evento is None:
                if self.fila.esvaziada:
                    break
                continue

            if self._publicar(evento):
                espera = self.cfg.retry_min
                # Durante o shutdown o evento está setado, então não espera e esvazia rápido
                self._dormir(self.cfg.delivery_delay)
            else:
                # Mosquitto/consumidor indisponível: o evento volta para a fila (nada se perde)
                self.fila.devolver(evento)
                self.metrics.inc("reenvios")
                self._dormir(espera)
                espera = min(espera * 2, self.cfg.retry_max)

        print("Fila processada. Consumidor encerrado.", flush=True)

    def _publicar(self, evento) -> bool:
        """True se o Mosquitto confirmou (PUBACK). Entrega at-least-once: o consumidor deduplica por event_id."""
        if not self.client.is_connected():
            return False

        topico = f"{self.cfg.delivery_prefix}/{evento['zone_id']}/{evento['metric_type']}"
        try:
            info = self.client.publish(topico, json.dumps(evento), qos=1)
            info.wait_for_publish(timeout=5)
        except (OSError, RuntimeError) as erro:
            print("ERRO NA PUBLICAÇÃO:", erro, flush=True)
            return False

        if not info.is_published():
            print("SEM CONFIRMAÇÃO, vai reenviar:", evento["event_id"], flush=True)
            return False

        print(f"ENTREGOU [{evento['status']}] {evento['event_id']}", flush=True)
        self.metrics.inc("entregues")
        return True

    # ---------- Estado (usado por /health e /metrics) ----------
    def _estado(self):
        return {
            "node_id": self.cfg.node_id,
            "zone_id": self.cfg.zone_id,
            "mqtt_conectado": self.client.is_connected(),
            "registrado_no_g1": self.registry.registered if self.registry else None,
            "tamanho_fila": self.fila.size(),
            "metricas": self.metrics.snapshot(),
        }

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
        if self.registry:
            self.registry.stop()   # sai do catálogo do G1 antes de parar de receber

        print("Aguardando processamento da fila...", flush=True)
        self.fila.close()
        consumidora.join(timeout=self.cfg.shutdown_timeout)
        if consumidora.is_alive():
            print("Tempo limite atingido. Ainda há eventos pendentes.", flush=True)

        self.client.disconnect()
        self.client.loop_stop()
        if self.health:
            self.health.shutdown()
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
        self.health = start_health_server(self.cfg.http_port, self._estado)
        if self.registry:
            self.registry.start()

        try:
            self._parar.wait()
        finally:
            self._encerrar(consumidora)