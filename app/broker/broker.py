import json
import signal
import threading
import time

import paho.mqtt.client as mqtt

from .event_queue import EventQueue, Resultado
from .events import motivo_invalido, segmento_valido
from .metrics import Metrics


class PublicacaoImpossivel(Exception):
    """Tópico/payload que o MQTT recusa: repetir não adianta."""


class Broker:
    """Serviço ponte do G2: recebe, valida, deduplica, prioriza, republica e confirma.

    Fluxo (docs/filas.md):
      city/{zona}/...  ->  valida -> dedup -> fila  ->  entrega/{zone_id}/{metric_type}
                                                    ->  PUBACK  ->  ack/{zone_id}/{sensor_id}

    ACKs: DELIVERED (após o PUBACK de entrega/), DUPLICATE (id já ENTREGUE),
    REJECTED (contrato inválido). Duplicado de um id ainda PENDENTE não gera ACK:
    o ACK do original sai quando ele for entregue.
    """

    def __init__(self, cfg):
        self.cfg = cfg
        self.metrics = Metrics()
        self.fila = EventQueue(cfg.max_fila, cfg.max_vistos, self.metrics)
        self._parar = threading.Event()
        self._conectado = threading.Event()

        # Client ID fixo + sessão persistente. Atenção: a sessão vive no broker onde
        # o cliente estava; após failover para B ela não existe, por isso a assinatura
        # é refeita a cada on_connect e a garantia fim a fim vem do ACK + outbox.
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
        self.client.max_queued_messages_set(5000)  # limita o acúmulo interno durante quedas

    # ------------------------------------------------------------ conexão
    def _on_connect(self, client, userdata, flags, reason_code, properties):
        if reason_code.is_failure:
            print("Falha na conexão MQTT:", reason_code, flush=True)
            return
        self._conectado.set()
        print(
            f"{self.cfg.node_id} conectado (sessão anterior: {flags.session_present}). "
            f"Assinando {self.cfg.sub_topics}",
            flush=True,
        )
        # Sempre reassina: após failover o proxy leva a conexão a um broker sem a sessão.
        result, _mid = client.subscribe([(topic, 1) for topic in self.cfg.sub_topics])
        if result != mqtt.MQTT_ERR_SUCCESS:
            print("Falha ao solicitar assinatura MQTT:", result, flush=True)

    def _on_disconnect(self, client, userdata, disconnect_flags, reason_code, properties):
        self._conectado.clear()
        if not self._parar.is_set():
            print("Conexão MQTT perdida; Paho tentará reconectar pelo proxy.", flush=True)

    # ------------------------------------------------------------ entrada
    def _on_message(self, client, userdata, msg):
        # Roda na thread de rede do Paho: nada aqui pode bloquear esperando PUBACK.
        if self._parar.is_set():
            return

        self.metrics.inc("recebidas")

        try:
            evento = json.loads(msg.payload.decode("utf-8"))
        except ValueError:  # JSON quebrado ou bytes não UTF-8
            self._rejeitar(msg, None, "json_invalido")
            return

        motivo = motivo_invalido(evento)
        if motivo:
            self._rejeitar(msg, evento, motivo)
            return

        resultado, expulso = self.fila.add(evento)

        if expulso is not None:
            self._dlq("dropped", "expulso_por_critical", msg.topic, expulso)

        if resultado is Resultado.DUPLICADO_ENTREGUE:
            self._ack(evento, "DUPLICATE")
        elif resultado is Resultado.FILA_CHEIA:
            self._dlq("dropped", "fila_cheia", msg.topic, evento)
        # ACEITO / DUPLICADO_PENDENTE: sem ACK agora (sai quando for entregue).
        # FECHADA: desligando; o produtor reenvia.

    def _rejeitar(self, msg, evento, motivo):
        print(f"MENSAGEM INVALIDA em {msg.topic}: {motivo}", flush=True)
        self.metrics.inc("invalidas")
        self._dlq("invalid", motivo, msg.topic, evento if evento is not None else msg.payload)
        # Só dá para confirmar a rejeição se ao menos event_id e sensor_id forem usáveis.
        if (
            isinstance(evento, dict)
            and isinstance(evento.get("event_id"), str)
            and evento["event_id"].strip()
            and segmento_valido(evento.get("sensor_id"))
        ):
            self._ack(evento, "REJECTED", motivo)

    # ------------------------------------------------- ACK e dead-letter
    def _enviar_controle(self, topico, payload):
        """Publica sem esperar PUBACK (seguro de qualquer thread). Se se perder, o
        produtor reenvia o evento e recebe DUPLICATE/DELIVERED de novo."""
        try:
            info = self.client.publish(topico, payload, qos=1)
        except ValueError as erro:
            print(f"Publicação recusada em {topico}: {erro}", flush=True)
            return False
        if info.rc != mqtt.MQTT_ERR_SUCCESS:
            print(f"Falha ao publicar em {topico}: código {info.rc}", flush=True)
            return False
        return True

    def _ack(self, evento, status, motivo=None):
        zone = evento.get("zone_id")
        if not segmento_valido(zone):
            zone = self.cfg.zone_id
        topico = f"{self.cfg.ack_topic_prefix}/{zone}/{evento['sensor_id']}"
        payload = json.dumps(
            {"event_id": evento["event_id"], "status": status, "reason": motivo},
            ensure_ascii=False,
            separators=(",", ":"),
        )
        if self._enviar_controle(topico, payload):
            self.metrics.inc("acks")

    def _dlq(self, categoria, detalhe, topico_origem, original):
        """Dead-letter básico. TODO(R8): limitar a taxa e cobrir duplicados."""
        if isinstance(original, (bytes, bytearray)):
            original = bytes(original[:1024]).decode("utf-8", "replace")
        topico = f"{self.cfg.dlq_topic_prefix}/{self.cfg.zone_id}/{categoria}"
        payload = json.dumps(
            {
                "motivo": categoria,
                "detalhe": detalhe,
                "topico_origem": topico_origem,
                "hora": int(time.time() * 1000),
                "evento": original,
            },
            ensure_ascii=False,
            default=str,
            separators=(",", ":"),
        )
        if self._enviar_controle(topico, payload):
            self.metrics.inc("dlq")

    # ------------------------------------------------------------- saída
    def _entregar(self):
        falhas = 0
        while True:
            evento = self.fila.get(timeout=0.5)
            if evento is None:
                if self.fila.esvaziada:
                    break
                continue

            event_id = evento["event_id"]
            try:
                entregue = self._publicar(evento)
            except PublicacaoImpossivel as erro:
                print(f"EVENTO DESCARTADO (tópico inválido) {event_id}: {erro}", flush=True)
                self.fila.descartar(event_id)
                self.metrics.inc("descartadas")
                self._dlq("dropped", f"topico_invalido: {erro}", "-", evento)
                continue
            except Exception as erro:  # a thread de entrega nunca pode morrer
                print(f"ERRO INESPERADO ao entregar {event_id}: {erro!r}", flush=True)
                self.fila.descartar(event_id)
                self.metrics.inc("descartadas")
                self._dlq("dropped", f"erro_interno: {erro!r}", "-", evento)
                continue

            if entregue:
                falhas = 0
                self.fila.concluir_entrega(event_id)  # PENDENTE -> ENTREGUE
                self.metrics.inc("entregues")
                print(f"ENTREGOU [{evento['status']}] {event_id}", flush=True)
                self._ack(evento, "DELIVERED")
                if not self._parar.is_set() and self.cfg.delivery_delay:
                    self._parar.wait(self.cfg.delivery_delay)
                continue

            # Falhou: devolve à fila (continua PENDENTE) e espera com backoff.
            self.fila.devolver(evento)
            self.metrics.inc("devolvidas")
            falhas += 1
            if self._parar.is_set():
                print("Desligando com eventos ainda não entregues.", flush=True)
                break
            espera = min(self.cfg.backoff_min * (2 ** (falhas - 1)), self.cfg.backoff_max)
            print(f"Evento {event_id} devolvido à fila; nova tentativa em {espera:.1f}s", flush=True)
            self._parar.wait(espera)

        print("Consumidor de entrega encerrado.", flush=True)

    def _publicar(self, evento) -> bool:
        """Uma tentativa de publicar em entrega/ e esperar o PUBACK.
        True = confirmado; False = falhou (o chamador devolve à fila)."""
        if not self._conectado.is_set():
            return False

        topico = (
            f"{self.cfg.delivery_topic_prefix}/"
            f"{evento['zone_id']}/{evento['metric_type']}"
        )
        payload = json.dumps(evento, ensure_ascii=False, separators=(",", ":"))

        try:
            info = self.client.publish(topico, payload, qos=1)
        except ValueError as erro:
            raise PublicacaoImpossivel(str(erro)) from erro

        try:
            if info.rc != mqtt.MQTT_ERR_SUCCESS:
                raise RuntimeError(f"publish retornou código {info.rc}")
            info.wait_for_publish(timeout=self.cfg.publish_timeout)
        except (OSError, RuntimeError, ValueError) as erro:
            print(f"Falha na publicação de {evento['event_id']}: {erro}", flush=True)
            return False

        if info.is_published():
            return True
        # Sem PUBACK no prazo: o Paho ainda pode reenviar sozinho. Se republicarmos,
        # o consumidor pode ver o evento 2x; ele deduplica por event_id (at-least-once).
        print(f"Sem PUBACK de {evento['event_id']} em {self.cfg.publish_timeout}s", flush=True)
        return False

    # ------------------------------------------------------- ciclo de vida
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

        # connect_async + loop_start: o próprio Paho repete a conexão inicial e as
        # reconexões (reconnect_delay_set) sempre pelo endereço do proxy.
        self.client.connect_async(
            self.cfg.mqtt_host, self.cfg.mqtt_port, keepalive=self.cfg.mqtt_keepalive
        )
        self.client.loop_start()

        consumidora = threading.Thread(target=self._entregar, name="entrega", daemon=True)
        consumidora.start()

        try:
            self._parar.wait()
        finally:
            self._encerrar(consumidora)