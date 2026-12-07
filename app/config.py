import os

from events import segmento_valido


class Config:
    """Le toda a configuracao das variaveis de ambiente, uma unica vez.

    Campos do G2 (J). A secao de registro e health (M) entra depois, em um PR curto.
    """

    def __init__(self):
        # Zona curta usada nos topicos: norte, sul ou centro (nao e o zone_id do payload)
        self.zone_id = os.getenv("ZONE_ID", "centro")
        if not segmento_valido(self.zone_id):
            raise ValueError(f"ZONE_ID invalido: {self.zone_id!r}")

        self.node_id = os.getenv("NODE_ID", f"g2-{self.zone_id}")  # client_id fixo (sessao persistente)

        # O G2 fala sempre com o proxy da zona, nunca direto com o Mosquitto A ou B
        self.mqtt_host = os.getenv("MQTT_HOST", f"mqtt-{self.zone_id}")
        self.mqtt_port = int(os.getenv("MQTT_PORT", 1883))
        self.keepalive = int(os.getenv("MQTT_KEEPALIVE", 15))  # curto: detecta queda do broker rapido

        # Filtros ESPECIFICOS da zona (nunca city/#): so o que este G2 precisa ler
        self.sub_topics = [
            f"city/{self.zone_id}/telemetry/+",
            f"city/{self.zone_id}/alerts/critical",
        ]

        self.delivery_delay = float(os.getenv("DELIVERY_DELAY", 0.5))
        self.backoff_min = float(os.getenv("BACKOFF_MIN", 0.5))  # espera apos 1a falha de publicacao
        self.backoff_max = float(os.getenv("BACKOFF_MAX", 8))
        self.max_fila = int(os.getenv("MAX_FILA", 1000))
        self.max_vistos = int(os.getenv("MAX_VISTOS", 10_000))  # janela de ids ENTREGUE
        # Precisa ser menor que o stop_grace_period do docker (padrao 10s)
        self.shutdown_timeout = float(os.getenv("SHUTDOWN_TIMEOUT", 8))
