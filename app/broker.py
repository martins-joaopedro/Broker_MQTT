import json
import signal
import threading

import paho.mqtt.client as mqtt

from event_queue import DUPLICADO_ENTREGUE, EventQueue
from events import evento_valido, segmento_valido
from metrics import Metrics


class Broker:
    """Servico do G2: assina city/<zona>/..., valida, deduplica, prioriza e publica em entrega/<zona>/...

    Entrega at-least-once com ACK de aplicacao (ack/<zona>/<sensor_id>):
      DELIVERED  o evento foi publicado em entrega/ e confirmado (PUBACK)
      DUPLICATE  esse event_id ja tinha sido entregue
      REJECTED   o evento nao respeita o contrato
    Sem ACK (fila cheia, G2 desligando, publicacao falhando) o produtor reenvia o mesmo event_id.
    """

    def __init__(self, cfg):
        self.cfg = cfg
        self.metrics = Metrics()
        self.fila = EventQueue(cfg.max_fila, cfg.max_vistos, self.metrics)
        self._parar = threading.Event()

        # client_id fixo + clean_session=False: o broker guarda o que chegar enquanto estivermos fora
        # (apos failover para o Mosquitto B a sessao nao existe la: reassinamos em _on_connect)
        self.client = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION2,
            client_id=cfg.node_id,
            clean_session=False,
        )
        self.client.on_connect = self._on_connect
        self.client.on_disconnect = self._on_disconnect
        self.client.on_message = self._on_message
        self.client.reconnect_delay_set(1, 30)

    # ---------- MQTT ----------
    def _on_connect(self, client, userdata, flags, reason_code, properties):
        if reason_code.is_failure:
            print("Falha na conexao MQTT:", reason_code, flush=True)
            return
        print(f"{self.cfg.node_id} conectado em {self.cfg.mqtt_host}. Assinando {self.cfg.sub_topics}", flush=True)
        client.subscribe([(topico, 1) for topico in self.cfg.sub_topics])

    def _on_disconnect(self, client, userdata, flags, reason_code, properties):
        if not self._parar.is_set():
            print(f"Conexao MQTT perdida ({reason_code}). Reconectando pelo proxy...", flush=True)

    def _on_message(self, client, userdata, msg):
        if self._parar.is_set():
            return  # sem ACK: o produtor reenvia depois

        self.metrics.inc("recebidas")

        try:
            evento = json.loads(msg.payload)
            if not evento_valido(evento):
                raise ValueError("campos ou valores invalidos")
        except (ValueError, TypeError) as erro:  # JSONDecodeError e UnicodeDecodeError herdam de ValueError
            print("MENSAGEM INVALIDA:", msg.payload[:60], flush=True)
            self.metrics.inc("invalidas")
            self._rejeitar(msg.payload, str(erro))
            return

        # ACEITO e DUPLICADO_PENDENTE: o ACK (DELIVERED) sai quando o original for entregue.
        # CHEIA e FECHADA: sem ACK, o produtor reenvia.
        if self.fila.admitir(evento) == DUPLICADO_ENTREGUE:
            self._ack(evento["sensor_id"], evento["event_id"], "DUPLICATE")

    # ---------- ACK ----------
    def _ack(self, sensor_id, event_id, status, reason=None):
        topico = f"ack/{self.cfg.zone_id}/{sensor_id}"
        corpo = {"event_id": event_id, "status": status, "reason": reason}
        try:
            self.client.publish(topico, json.dumps(corpo), qos=1)  # sem esperar: pode estar no callback de rede
        except (OSError, RuntimeError, ValueError) as erro:
            print("ERRO AO ENVIAR ACK:", erro, flush=True)  # o produtor reenvia e recebe DUPLICATE
            return
        self.metrics.inc("acks")

    def _rejeitar(self, payload, motivo):
        """ACK REJECTED, se o payload ao menos disser de quem e (senao nao ha para quem responder)."""
        try:
            doc = json.loads(payload)
        except (ValueError, TypeError):
            return
        if not isinstance(doc, dict) or not segmento_valido(doc.get("sensor_id")):
            return
        event_id = doc.get("event_id")
        self._ack(doc["sensor_id"], event_id if isinstance(event_id, str) else None, "REJECTED", motivo)

    # ---------- Entrega ----------
    def _entregar(self):
        espera = self.cfg.backoff_min
        while True:
            evento = self.fila.get(timeout=0.5)
            if evento is None:
                if self.fila.esvaziada:
                    break
                continue

            if self._publicar(evento):
                espera = self.cfg.backoff_min
                # Durante o shutdown o evento esta setado, entao nao espera e esvazia rapido
                self._parar.wait(self.cfg.delivery_delay)
                continue

            self.fila.devolver(evento)
            self.metrics.inc("devolvidas")
            if self._parar.is_set():
                break  # desligando: nao insiste; sem ACK o produtor reenvia
            self._parar.wait(espera)
            espera = min(espera * 2, self.cfg.backoff_max)

        print("Fila processada. Consumidor encerrado.", flush=True)

    def _publicar(self, evento) -> bool:
        """Publica em entrega/ e so com o PUBACK marca ENTREGUE e emite o ACK DELIVERED."""
        if not self.client.is_connected():
            return False  # evita que o paho enfileire a mensagem por conta propria e duplique depois

        topico = f"entrega/{self.cfg.zone_id}/{evento['metric_type']}"
        try:
            info = self.client.publish(topico, json.dumps(evento), qos=1)
            info.wait_for_publish(timeout=5)
        except (OSError, RuntimeError, ValueError) as erro:
            print("ERRO NA PUBLICACAO:", erro, flush=True)
            return False

        if not info.is_published():
            print("FALHA NA ENTREGA (sem PUBACK):", evento["event_id"], flush=True)
            return False

        self.fila.marcar_entregue(evento["event_id"])
        self.metrics.inc("entregues")
        print(f"ENTREGOU [{evento['status']}] {evento['event_id']}", flush=True)
        self._ack(evento["sensor_id"], evento["event_id"], "DELIVERED")
        return True

    # ---------- Ciclo de vida ----------
    def _conectar(self) -> bool:
        while not self._parar.is_set():
            try:
                self.client.connect(self.cfg.mqtt_host, self.cfg.mqtt_port, keepalive=self.cfg.keepalive)
                return True
            except OSError:
                print(f"Aguardando o proxy {self.cfg.mqtt_host}...", flush=True)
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
            print("Tempo limite atingido. Ainda ha eventos pendentes.", flush=True)

        self.client.disconnect()
        self.client.loop_stop()
        print("Metricas finais:", {**self.metrics.snapshot(), "tamanho_fila": self.fila.size()}, flush=True)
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
