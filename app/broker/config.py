import os


def _zona_curta(zone_id: str) -> str:
    """'zona-norte-jf' -> 'norte'; 'centro' -> 'centro'."""
    sem_prefixo = zone_id[5:] if zone_id.startswith("zona-") else zone_id
    return sem_prefixo.split("-")[0]


class Config:
    """Lê toda a configuração das variáveis de ambiente, uma única vez."""

    def __init__(self):
        self.mqtt_host = os.getenv("MQTT_HOST", "localhost")
        self.mqtt_port = int(os.getenv("MQTT_PORT", 1883))
        self.mqtt_keepalive = int(os.getenv("MQTT_KEEPALIVE", 10))

        self.zone_id = os.getenv("ZONE_ID", "centro")          # ex.: zona-norte-jf
        self.zona = os.getenv("ZONA", _zona_curta(self.zone_id))  # ex.: norte
        self.node_id = os.getenv("NODE_ID", f"g2-{self.zone_id}")

        # Entrada: SEMPRE filtros específicos da zona, nunca city/#.
        padrao = f"city/{self.zona}/telemetry/+,city/{self.zona}/alerts/critical"
        self.sub_topics = [
            t.strip()
            for t in os.getenv("MQTT_SUB_TOPICS", padrao).split(",")
            if t.strip()
        ]
        self._validar_filtros()

        # Saída (contrato em docs/filas.md).
        self.delivery_topic_prefix = os.getenv("DELIVERY_TOPIC_PREFIX", "entrega")
        self.ack_topic_prefix = os.getenv("ACK_TOPIC_PREFIX", "ack")
        self.dlq_topic_prefix = os.getenv("DLQ_TOPIC_PREFIX", "dlq")

        # Publicação em entrega/: uma tentativa por ciclo; se falhar, o evento
        # volta para a fila e o próximo ciclo espera um backoff exponencial.
        self.publish_timeout = float(os.getenv("PUBLISH_TIMEOUT", 7))
        self.backoff_min = float(os.getenv("BACKOFF_MIN", 0.5))
        self.backoff_max = float(os.getenv("BACKOFF_MAX", 10))

        # Processamento.
        self.delivery_delay = float(os.getenv("DELIVERY_DELAY", 0.8))
        self.max_fila = int(os.getenv("MAX_FILA", 1000))
        self.max_vistos = int(os.getenv("MAX_VISTOS", 10_000))  # janela de ids ENTREGUE

        # Precisa ser menor que o stop_grace_period do Docker.
        self.shutdown_timeout = float(os.getenv("SHUTDOWN_TIMEOUT", 8))

    def _validar_filtros(self):
        if not self.sub_topics:
            raise ValueError("MQTT_SUB_TOPICS vazio")
        for filtro in self.sub_topics:
            if "#" in filtro or not filtro.startswith("city/"):
                raise ValueError(
                    f"filtro de assinatura proibido: {filtro!r} "
                    "(use filtros específicos sob city/, sem '#')"
                )