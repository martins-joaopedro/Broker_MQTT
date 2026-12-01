import os


class Config:
    """Lê toda a configuração das variáveis de ambiente, uma única vez."""

    def __init__(self):
        self.mqtt_host = os.getenv("MQTT_HOST", "localhost")
        self.mqtt_port = int(os.getenv("MQTT_PORT", 1883))
        self.zone_id = os.getenv("ZONE_ID", "zona-centro-jf")
        self.node_id = os.getenv("NODE_ID", f"g2-{self.zone_id}")
        padrao = f"city/{self.zone_id}/telemetry/+,city/{self.zone_id}/alerts/critical"
        subs = os.getenv("MQTT_SUB_TOPICS") or os.getenv("MQTT_SUB_TOPIC") or padrao
        self.sub_topics = [t.strip() for t in subs.split(",") if t.strip()]
        self.delivery_delay = float(os.getenv("DELIVERY_DELAY", 0.5))
        self.max_fila = int(os.getenv("MAX_FILA", 1000))
        self.max_vistos = int(os.getenv("MAX_VISTOS", 10_000))
        self.retry_min = float(os.getenv("RETRY_MIN", 0.5))
        self.retry_max = float(os.getenv("RETRY_MAX", 10))
        self.shutdown_timeout = float(os.getenv("SHUTDOWN_TIMEOUT", 8))

        self.registry_url = os.getenv("REGISTRY_URL", "")        # vazio = registro no G1 desligado
        self.advertise_host = os.getenv("ADVERTISE_HOST", "")    # endereço do MOSQUITTO anunciado ao G1
        self.advertise_port = int(os.getenv("ADVERTISE_PORT", 1883))
        self.registry_ttl = int(os.getenv("REGISTRY_TTL", 15))
        self.http_port = int(os.getenv("HTTP_PORT", 8081))       # /health e /metrics