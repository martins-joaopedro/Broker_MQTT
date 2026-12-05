import os


class Config:
    """Lê toda a configuração das variáveis de ambiente, uma única vez."""

    def __init__(self):
        self.mqtt_host = os.getenv("MQTT_HOST", "localhost")
        self.mqtt_port = int(os.getenv("MQTT_PORT", 1883))
        self.zone_id = os.getenv("ZONE_ID", "centro")
        self.node_id = os.getenv("NODE_ID", f"g2-{self.zone_id}")
        # Entrada: SÓ telemetria e alerta crítico, de qualquer zona (um sensor em failover publica
        # no broker de outra região). Nada de "#": pegaria status, comandos de atuador e a própria saída.
        # MQTT_SUB_TOPICS (lista separada por vírgula) sobrescreve o padrão.
        padrao = "city/+/telemetry/+,city/+/alerts/critical"
        subs = os.getenv("MQTT_SUB_TOPICS") or os.getenv("MQTT_SUB_TOPIC") or padrao
        self.sub_topics = [t.strip() for t in subs.split(",") if t.strip()]
        self.delivery_prefix = os.getenv("DELIVERY_TOPIC_PREFIX", "entrega").strip("/")
        self.delivery_delay = float(os.getenv("DELIVERY_DELAY", 0.5))
        self.max_fila = int(os.getenv("MAX_FILA", 1000))
        self.max_vistos = int(os.getenv("MAX_VISTOS", 10_000))
        # Precisa ser menor que o stop_grace_period do docker (padrão 10s)
        self.shutdown_timeout = float(os.getenv("SHUTDOWN_TIMEOUT", 8))