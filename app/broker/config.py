
import os


class Config:
    """Lê toda a configuração das variáveis de ambiente, uma única vez."""

    def __init__(self):
        self.mqtt_host = os.getenv("MQTT_HOST", "localhost")
        self.mqtt_port = int(os.getenv("MQTT_PORT", 1883))
        self.zone_id = os.getenv("ZONE_ID", "centro")
        self.node_id = os.getenv("NODE_ID", f"g2-{self.zone_id}")
        
        self.sub_topics = os.getenv(
            "MQTT_SUB_TOPICS",
            "city/+/telemetry/+,city/+/alerts/critical"
        ).split(",")

        # Configuração da publicação dos eventos processados.
        self.delivery_topic_prefix = os.getenv(
            "DELIVERY_TOPIC_PREFIX", "entrega"
        )
        self.publish_retries = int(os.getenv("PUBLISH_RETRIES", 5))
        self.publish_timeout = float(os.getenv("PUBLISH_TIMEOUT", 7))

        # Configuração do processamento.
        self.delivery_delay = float(os.getenv("DELIVERY_DELAY", 0.8))
        self.max_fila = int(os.getenv("MAX_FILA", 1000))
        self.max_vistos = int(os.getenv("MAX_VISTOS", 10_000))

        # Precisa ser menor que o stop_grace_period do Docker.
        self.shutdown_timeout = float(os.getenv("SHUTDOWN_TIMEOUT", 8))
