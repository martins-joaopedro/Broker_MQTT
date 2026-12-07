import threading


class Metrics:
    """Contadores thread-safe."""

    NOMES = (
        "recebidas",
        "invalidas",
        "duplicadas",
        "descartadas",
        "entregues",
        "devolvidas",  # publicacao falhou e o evento voltou para a fila
        "acks",  # ACKs de aplicacao emitidos (DELIVERED, DUPLICATE ou REJECTED)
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
