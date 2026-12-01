import os


class Config:
    """Lê toda a configuração das variáveis de ambiente, uma única vez."""

    def __init__(self):
        self.mqtt_host = os.getenv("MQTT_HOST", "localhost")
        self.mqtt_port = int(os.getenv("MQTT_PORT", 1883))
        self.zone_id = os.getenv("ZONE_ID", "centro")
        self.node_id = os.getenv("NODE_ID", f"g2-{self.zone_id}")
        self.sub_topic = os.getenv("MQTT_SUB_TOPIC", "smartcity/#")
        self.delivery_delay = float(os.getenv("DELIVERY_DELAY", 0.5))
        self.max_fila = int(os.getenv("MAX_FILA", 1000))
        self.max_vistos = int(os.getenv("MAX_VISTOS", 10_000))
        # Precisa ser menor que o stop_grace_period do docker (padrão 10s)
        self.shutdown_timeout = float(os.getenv("SHUTDOWN_TIMEOUT", 8))
