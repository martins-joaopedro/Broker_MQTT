import heapq
import itertools
import threading
from collections import OrderedDict
from enum import Enum

from .events import PRIO


class Resultado(Enum):
    ACEITO = "aceito"
    DUPLICADO_PENDENTE = "duplicado_pendente"    # original ainda na fila / em publicação
    DUPLICADO_ENTREGUE = "duplicado_entregue"    # original já foi entregue
    FILA_CHEIA = "fila_cheia"
    FECHADA = "fechada"


class EventQueue:
    """Fila de prioridade com deduplicação por estado de event_id.

    Estados de um event_id:
      PENDENTE  - aceito e ainda não entregue (na fila ou em publicação).
      ENTREGUE  - PUBACK de entrega/ recebido. Só os últimos `max_vistos` são lembrados.
      (ausente) - nunca visto, expulso/descartado, ou fora da janela.

    - CRITICAL_ALERT sai antes de WARNING, que sai antes de NORMAL (FIFO por prioridade).
    - Fila cheia: só um CRITICAL_ALERT entra, expulsando o evento de menor prioridade
      (NORMAL antes de WARNING, o mais antigo). O id expulso é liberado.
    - devolver() recoloca um evento cuja publicação falhou, à frente dos da mesma prioridade.
    - close() impede novas entradas mas deixa esvaziar o que já está dentro.
    """

    def __init__(self, max_size, max_vistos, metrics):
        self._max_size = max_size
        self._max_vistos = max_vistos
        self._metrics = metrics

        self._heap = []
        self._ordem = itertools.count()
        self._ordem_devolvidos = itertools.count(-1, -1)  # negativos: furam a fila
        self._pendentes = set()
        self._entregues = OrderedDict()
        self._fechada = False
        self._cond = threading.Condition()

    # ------------------------------------------------------------ entrada
    def add(self, evento):
        """Devolve (Resultado, evento_expulso_ou_None)."""
        event_id = evento["event_id"]

        with self._cond:
            if self._fechada:
                return Resultado.FECHADA, None

            if event_id in self._pendentes:
                self._metrics.inc("duplicadas")
                print("DUPLICADO (pendente):", event_id, flush=True)
                return Resultado.DUPLICADO_PENDENTE, None

            if event_id in self._entregues:
                self._metrics.inc("duplicadas")
                print("DUPLICADO (entregue):", event_id, flush=True)
                return Resultado.DUPLICADO_ENTREGUE, None

            expulso = None
            if len(self._heap) >= self._max_size:
                expulso = self._abrir_vaga(evento)
                if expulso is None:
                    self._metrics.inc("descartadas")
                    print("FILA CHEIA, descartado:", event_id, flush=True)
                    return Resultado.FILA_CHEIA, None

            heapq.heappush(self._heap, (PRIO[evento["status"]], next(self._ordem), evento))
            self._pendentes.add(event_id)  # só registra depois de aceitar
            self._cond.notify()
            return Resultado.ACEITO, expulso

    def _abrir_vaga(self, evento):
        """Chamar com o lock. Só CRITICAL expulsa; a vítima é a de menor prioridade
        (NORMAL, depois WARNING) e, entre iguais, a mais antiga. Devolve o expulso."""
        if evento["status"] != "CRITICAL_ALERT":
            return None

        candidatos = [i for i in self._heap if i[0] > PRIO["CRITICAL_ALERT"]]
        if not candidatos:
            return None

        vitima = max(candidatos, key=lambda i: (i[0], -i[1]))
        self._heap.remove(vitima)
        heapq.heapify(self._heap)
        self._pendentes.discard(vitima[2]["event_id"])  # libera o id: o produtor vai reenviar
        self._metrics.inc("descartadas")
        print(
            f"{vitima[2]['status']} removido p/ dar espaço ao CRITICAL:",
            vitima[2]["event_id"],
            flush=True,
        )
        return vitima[2]

    # ------------------------------------------------------------- saída
    def get(self, timeout=None):
        """Devolve o evento mais prioritário (continua PENDENTE até concluir_entrega /
        descartar), ou None se estourar o timeout / fila encerrada."""
        with self._cond:
            if not self._heap and not self._fechada:
                self._cond.wait(timeout)
            if self._heap:
                return heapq.heappop(self._heap)[2]
            return None

    def devolver(self, evento):
        """Publicação falhou: o evento volta à fila e continua PENDENTE."""
        with self._cond:
            self._pendentes.add(evento["event_id"])
            heapq.heappush(
                self._heap,
                (PRIO[evento["status"]], next(self._ordem_devolvidos), evento),
            )
            self._cond.notify()

    def concluir_entrega(self, event_id):
        """PUBACK recebido: PENDENTE -> ENTREGUE (janela limitada a max_vistos)."""
        with self._cond:
            self._pendentes.discard(event_id)
            self._entregues[event_id] = None
            self._entregues.move_to_end(event_id)
            while len(self._entregues) > self._max_vistos:
                self._entregues.popitem(last=False)

    def descartar(self, event_id):
        """Descarte definitivo: libera o id (não fica nem PENDENTE nem ENTREGUE)."""
        with self._cond:
            self._pendentes.discard(event_id)

    def estado(self, event_id):
        with self._cond:
            if event_id in self._pendentes:
                return "PENDENTE"
            if event_id in self._entregues:
                return "ENTREGUE"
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