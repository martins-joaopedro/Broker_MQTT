import os


class Config:
    """Lê toda a configuração das variáveis de ambiente, uma única vez."""

    def __init__(self):
        self.mqtt_host = os.getenv("MQTT_HOST", "localhost")
        self.mqtt_port = int(os.getenv("MQTT_PORT", 1883))
        # Valores do contrato: zona-norte-jf, zona-sul-jf, zona-centro-jf (são os que o G1 e o G7 usam)
        self.zone_id = os.getenv("ZONE_ID", "zona-centro-jf")
        self.node_id = os.getenv("NODE_ID", f"g2-{self.zone_id}")
        # Entrada: tópicos do README, só da própria zona (não assinar "#": pega status, ack e comandos).
        # MQTT_SUB_TOPICS (lista separada por vírgula) sobrescreve o padrão.
        padrao = f"city/{self.zone_id}/telemetry/+,city/{self.zone_id}/alerts/critical"
        subs = os.getenv("MQTT_SUB_TOPICS") or os.getenv("MQTT_SUB_TOPIC") or padrao
        self.sub_topics = [t.strip() for t in subs.split(",") if t.strip()]
        self.delivery_prefix = os.getenv("DELIVERY_TOPIC_PREFIX", "entrega").strip("/")
        self.delivery_delay = float(os.getenv("DELIVERY_DELAY", 0.5))
        self.max_fila = int(os.getenv("MAX_FILA", 1000))
        self.max_vistos = int(os.getenv("MAX_VISTOS", 10_000))
        # Reenvio quando a publicação falha (backoff exponencial entre os dois valores)
        self.retry_min = float(os.getenv("RETRY_MIN", 0.5))
        self.retry_max = float(os.getenv("RETRY_MAX", 10))
        # Precisa ser menor que o stop_grace_period do docker (use 20s no compose)
        self.shutdown_timeout = float(os.getenv("SHUTDOWN_TIMEOUT", 8))

        # --- Integração (M) ---
        # Aceita REGISTRY_URL (http://host:porta) ou REGISTRY_ADDR (host:porta), como no compose.
        reg = os.getenv("REGISTRY_URL") or os.getenv("REGISTRY_ADDR", "")
        self.registry_url = reg if (not reg or reg.startswith("http")) else f"http://{reg}"   # vazio = desligado
        self.advertise_host = os.getenv("ADVERTISE_HOST", "")    # endereço do MOSQUITTO anunciado ao G1
        self.advertise_port = int(os.getenv("ADVERTISE_PORT", 1883))
        self.registry_ttl = int(os.getenv("REGISTRY_TTL", 15))
        self.http_port = int(os.getenv("HTTP_PORT", 8081))       # /health e /metrics