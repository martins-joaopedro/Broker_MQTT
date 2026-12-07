import heapq
import itertools
import threading
from collections import OrderedDict

from events import PRIO

# Resultado de admitir(): o broker decide o ACK com base nele
ACEITO = "ACEITO"
DUPLICADO_PENDENTE = "DUPLICADO_PENDENTE"  # id ja esta na fila (ou sendo publicado)
DUPLICADO_ENTREGUE = "DUPLICADO_ENTREGUE"  # id ja foi entregue
CHEIA = "CHEIA"
FECHADA = "FECHADA"


class EventQueue:
    """Fila de prioridade com deduplicacao por estado e descarte inteligente.

    Estado de cada event_id:
      PENDENTE  - aceito, ainda nao confirmado pelo barramento de saida (na fila ou em publicacao)
      ENTREGUE  - publicado em entrega/ e confirmado (PUBACK); lembrado numa janela de `max_vistos` ids

    - CRITICAL_ALERT sai antes de WARNING, que sai antes de NORMAL (FIFO dentro da mesma prioridade).
    - Fila cheia: so um CRITICAL_ALERT entra, expulsando o NORMAL mais antigo (o id expulso e liberado,
      para o produtor poder reenviar).
    - devolver() recoloca na fila um evento cuja publicacao falhou; ele continua PENDENTE.
    - close() impede novas entradas mas deixa esvaziar o que ja esta dentro.
    """

    def __init__(self, max_size, max_vistos, metrics):
        self._max_size = max_size
        self._max_vistos = max_vistos
        self._metrics = metrics

        self._heap = []
        self._ordem = itertools.count()
        self._retorno = itertools.count(-1, -1)  # devolvidos furam a fila dentro da propria prioridade
        self._pendentes = set()
        self._entregues = OrderedDict()
        self._fechada = False
        self._cond = threading.Condition()

    # ---------- entrada ----------
    def admitir(self, evento) -> str:
        event_id = evento["event_id"]

        with self._cond:
            if self._fechada:
                return FECHADA

            if event_id in self._entregues:
                self._metrics.inc("duplicadas")
                print("DUPLICADO (ja entregue):", event_id, flush=True)
                return DUPLICADO_ENTREGUE

            if event_id in self._pendentes:
                self._metrics.inc("duplicadas")
                print("DUPLICADO (ainda pendente):", event_id, flush=True)
                return DUPLICADO_PENDENTE

            if len(self._heap) >= self._max_size and not self._abrir_vaga(evento):
                self._metrics.inc("descartadas")
                print("FILA CHEIA, descartado:", event_id, flush=True)
                return CHEIA

            heapq.heappush(self._heap, (PRIO[evento["status"]], next(self._ordem), evento))
            self._pendentes.add(event_id)  # so registra o id depois de aceitar o evento
            self._cond.notify()
            return ACEITO

    def add(self, evento) -> bool:
        """Atalho: True so se o evento entrou na fila."""
        return self.admitir(evento) == ACEITO

    def _abrir_vaga(self, evento) -> bool:
        """Chamar com o lock. So critico pode expulsar um NORMAL (o mais antigo)."""
        if evento["status"] != "CRITICAL_ALERT":
            return False

        normais = [i for i in self._heap if i[0] == PRIO["NORMAL"]]
        if not normais:
            return False

        removido = min(normais)  # menor 'ordem' = mais antigo
        self._heap.remove(removido)
        heapq.heapify(self._heap)
        self._pendentes.discard(removido[2]["event_id"])  # libera o id: o produtor vai reenviar
        self._metrics.inc("descartadas")
        print("NORMAL removido p/ dar espaco ao CRITICAL:", removido[2]["event_id"], flush=True)
        return True

    # ---------- saida ----------
    def get(self, timeout=None):
        """Devolve o evento mais prioritario, ou None se estourar o timeout / fila encerrada.

        O evento continua PENDENTE ate marcar_entregue() ou ate ser devolvido com devolver()."""
        with self._cond:
            if not self._heap and not self._fechada:
                self._cond.wait(timeout)
            if self._heap:
                return heapq.heappop(self._heap)[2]
            return None

    def marcar_entregue(self, event_id):
        with self._cond:
            self._pendentes.discard(event_id)
            self._entregues[event_id] = None
            if len(self._entregues) > self._max_vistos:
                self._entregues.popitem(last=False)  # esquece o mais antigo

    def devolver(self, evento):
        """A publicacao falhou: o evento volta para a fila (segue PENDENTE, sem ACK)."""
        with self._cond:
            if evento["event_id"] not in self._pendentes:
                return
            heapq.heappush(self._heap, (PRIO[evento["status"]], next(self._retorno), evento))
            self._cond.notify()

    # ---------- ciclo de vida ----------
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
