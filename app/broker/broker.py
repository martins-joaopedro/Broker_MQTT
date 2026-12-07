import json
import signal
import threading
import time

import paho.mqtt.client as mqtt

from .event_queue import EventQueue
from .events import evento_valido
from .metrics import Metrics


class Broker:
    """Serviço ponte do G2: recebe, valida, deduplica, prioriza e republica."""

    def __init__(self, cfg):
        self.cfg = cfg
        self.metrics = Metrics()
        self.fila = EventQueue(cfg.max_fila, cfg.max_vistos, self.metrics)
        self._parar = threading.Event()
        self._conectado = threading.Event()

        # Client ID fixo + sessão persistente: o Mosquitto mantém assinatura e
        # mensagens QoS 1 destinadas ao cliente enquanto ele estiver desconectado.
        self.client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            client_id=cfg.node_id,
            clean_session=False,
            protocol=mqtt.MQTTv311,
        )
        self.client.on_connect = self._on_connect
        self.client.on_disconnect = self._on_disconnect
        self.client.on_message = self._on_message
        self.client.reconnect_delay_set(min_delay=1, max_delay=30)
        self.client.max_inflight_messages_set(20)

    def _on_connect(self, client, userdata, flags, reason_code, properties):
        if reason_code.is_failure:
            print("Falha na conexão MQTT:", reason_code, flush=True)
            return
        self._conectado.set()
        
        
        ##################
        print(f"{self.cfg.node_id} conectado. Assinando {self.cfg.sub_topics}", flush=True)
        
        ##################################      
        result, _mid = client.subscribe([
            (topic.strip(), 1)
            for topic in self.cfg.sub_topics
        ])
        
        
        if result != mqtt.MQTT_ERR_SUCCESS:
            print("Falha ao solicitar assinatura MQTT:", result, flush=True)

    def _on_disconnect(self, client, userdata, disconnect_flags, reason_code, properties):
        self._conectado.clear()
        if not self._parar.is_set():
            print("Conexão MQTT perdida; Paho tentará reconectar.", flush=True)

    def _on_message(self, client, userdata, msg):
        if self._parar.is_set():
            return
    
        self.metrics.inc("recebidas")
    
        if "/sensors/" in msg.topic and msg.topic.endswith("/status"):
            try:
                status = json.loads(msg.payload.decode("utf-8"))
                print(
                    f"STATUS DO SENSOR: {status}",
                    flush=True
                )
                return
            except (ValueError, TypeError, UnicodeDecodeError) as erro:
                print(f"STATUS INVALIDO em {msg.topic}: {erro}", flush=True)
                self.metrics.inc("invalidas")
                return
    
        try:
            evento = json.loads(msg.payload.decode("utf-8"))
            if not evento_valido(evento):
                raise ValueError("campos ou valores inválidos")
        except (ValueError, TypeError, UnicodeDecodeError) as erro:
            print(f"MENSAGEM INVALIDA em {msg.topic}: {erro}", flush=True)
            self.metrics.inc("invalidas")
            return
    
        if not self.fila.add(evento):
            return

    def _entregar(self):
        while True:
            evento = self.fila.get(timeout=0.5)
            if evento is None:
                if self.fila.esvaziada:
                    break
                continue

            try:
                self._publicar(evento)
            except Exception as erro:  # a thread de entrega nunca pode morrer
                print(f"ERRO INESPERADO ao entregar {evento.get('event_id')}: {erro!r}", flush=True)
                self.metrics.inc("descartadas")
            if not self._parar.is_set() and self.cfg.delivery_delay:
                self._parar.wait(self.cfg.delivery_delay)

        print("Fila processada. Consumidor encerrado.", flush=True)

    def _publicar(self, evento):
        topico = (
            f"{self.cfg.delivery_topic_prefix}/"
            f"{evento['zone_id']}/{evento['metric_type']}"
        )
        payload = json.dumps(evento, ensure_ascii=False, separators=(",", ":"))

        for tentativa in range(1, self.cfg.publish_retries + 1):
            try:
                info = self.client.publish(topico, payload, qos=1)
                if info.rc != mqtt.MQTT_ERR_SUCCESS:
                    raise RuntimeError(f"publish retornou código {info.rc}")
                info.wait_for_publish(timeout=self.cfg.publish_timeout)
                if info.is_published():
                    print(f"ENTREGOU [{evento['status']}] {evento['event_id']}", flush=True)
                    self.metrics.inc("entregues")
                    return True
                raise TimeoutError("confirmação MQTT não recebida dentro do prazo")
            except ValueError as erro:
                # Tópico/payload inválido: retentar não adianta, descarta já.
                print(f"EVENTO DESCARTADO (tópico inválido) {evento['event_id']}: {erro}", flush=True)
                self.metrics.inc("descartadas")
                return False
            except (OSError, RuntimeError, TimeoutError) as erro:
                print(
                    f"Falha na publicação ({tentativa}/{self.cfg.publish_retries}) "
                    f"de {evento['event_id']}: {erro}",
                    flush=True,
                )
                if tentativa < self.cfg.publish_retries:
                    time.sleep(min(tentativa, 3))

        self.metrics.inc("descartadas")
        print("EVENTO DESCARTADO após esgotar retentativas:", evento["event_id"], flush=True)
        return False

    def _conectar(self) -> bool:
        while not self._parar.is_set():
            try:
                self.client.connect(self.cfg.mqtt_host, self.cfg.mqtt_port, keepalive=10)
                return True
            except OSError as erro:
                print(f"Aguardando Mosquitto ({erro})...", flush=True)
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
        print(
            "Métricas finais:",
            {**self.metrics.snapshot(), "tamanho_fila": self.fila.size()},
            flush=True,
        )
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