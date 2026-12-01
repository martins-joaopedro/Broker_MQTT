import heapq
import itertools
import threading
from collections import deque

from events import PRIO


class EventQueue:
    """Fila de prioridade com deduplicação e descarte inteligente.

    - CRITICAL_ALERT sai antes de WARNING, que sai antes de NORMAL (FIFO dentro da mesma prioridade).
    - event_id repetido é ignorado (guarda só os últimos `max_vistos`).
    - Fila cheia: só um CRITICAL_ALERT entra, expulsando o NORMAL mais antigo.
    - close() impede novas entradas mas deixa esvaziar o que já está dentro.
    - devolver() recoloca um evento que não conseguiu ser entregue (reenvio).
    """

    def __init__(self, max_size, max_vistos, metrics):
        self._max_size = max_size
        self._max_vistos = max_vistos
        self._metrics = metrics

        self._heap = []
        self._ordem = itertools.count()
        self._frente = itertools.count(1)   # ordens negativas: furam a fila dentro da mesma prioridade
        self._vistos = set()
        self._ordem_vistos = deque()
        self._fechada = False
        self._cond = threading.Condition()

    def add(self, evento) -> bool:
        event_id = evento["event_id"]

        with self._cond:
            if self._fechada:
                return False

            if event_id in self._vistos:
                self._metrics.inc("duplicadas")
                print("DUPLICADO descartado:", event_id, flush=True)
                return False

            if len(self._heap) >= self._max_size and not self._abrir_vaga(evento):
                self._metrics.inc("descartadas")
                print("FILA CHEIA, descartado:", event_id, flush=True)
                return False

            item = (PRIO[evento["status"]], next(self._ordem), evento)
            heapq.heappush(self._heap, item)

            # Só registra o id depois de aceitar o evento
            self._vistos.add(event_id)
            self._ordem_vistos.append(event_id)
            if len(self._ordem_vistos) > self._max_vistos:
                self._vistos.discard(self._ordem_vistos.popleft())

            self._cond.notify()
            return True

    def devolver(self, evento):
        """Recoloca um evento cuja entrega falhou. Não passa pela deduplicação (o id já foi visto),
        ignora o limite (é no máximo 1 evento em trânsito) e sai antes dos demais da mesma prioridade."""
        with self._cond:
            heapq.heappush(self._heap, (PRIO[evento["status"]], -next(self._frente), evento))
            self._cond.notify()

    def _abrir_vaga(self, evento) -> bool:
        """Chamar com o lock. Só crítico pode expulsar um NORMAL (o mais antigo)."""
        if evento["status"] != "CRITICAL_ALERT":
            return False

        normais = [i for i in self._heap if i[0] == PRIO["NORMAL"]]
        if not normais:
            return False

        removido = min(normais)  # menor 'ordem' = mais antigo
        self._heap.remove(removido)
        heapq.heapify(self._heap)
        self._metrics.inc("descartadas")
        print("NORMAL removido p/ dar espaço ao CRITICAL:", removido[2]["event_id"], flush=True)
        return True

    def get(self, timeout=None):
        """Devolve o evento mais prioritário, ou None se estourar o timeout / fila encerrada."""
        with self._cond:
            if not self._heap and not self._fechada:
                self._cond.wait(timeout)
            if self._heap:
                return heapq.heappop(self._heap)[2]
            return None

    def close(self):
        with self._cond:
            self._fechada = True
            self._cond.notify_all()

    @property
    def esvaziada(self) -> bool:
        with self._cond:
            return self._fechada and not self._heap

    def size(self) -> int:
        with self._cond:
            return len(self._heap)
