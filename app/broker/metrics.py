import threading


class Metrics:
    """Contadores thread-safe."""

    NOMES = (
        "recebidas",
        "invalidas",
        "duplicadas",
        "descartadas",
        "entregues",
        "devolvidas",  # publicação falhou e o evento voltou para a fila
        "acks",        # ACKs de aplicação publicados
        "dlq",         # mensagens enviadas ao dead-letter
    )

    def __init__(self):
        self._lock = threading.Lock()
        self._contadores = {nome: 0 for nome in self.NOMES}

    def inc(self, nome):
        with self._lock:
            self._contadores[nome] += 1

    def snapshot(self):
        with self._lock:
            return dict(self._contadores)