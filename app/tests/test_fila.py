"""EventQueue: prioridade, deduplicacao por estado (PENDENTE/ENTREGUE) e descarte. Substitui test_event_queue.py."""
from aaaaa.broker.event_queue import ACEITO, CHEIA, DUPLICADO_ENTREGUE, DUPLICADO_PENDENTE, EventQueue
from aaaaa.broker.metrics import Metrics


def ev(i, status="NORMAL"):
    return {"event_id": f"evt-{i}", "status": status}


def nova(max_size=3, max_vistos=100):
    m = Metrics()
    return EventQueue(max_size, max_vistos, m), m


def entregar(q, timeout=0.1):
    """Simula o que o broker faz: tira da fila e marca ENTREGUE."""
    e = q.get(timeout)
    q.marcar_entregue(e["event_id"])
    return e


def test_critico_sai_primeiro():
    q, _ = nova()
    q.add(ev(1)); q.add(ev(2)); q.add(ev(3, "CRITICAL_ALERT"))
    assert q.get(0.1)["event_id"] == "evt-3"
    assert q.get(0.1)["event_id"] == "evt-1"  # FIFO entre iguais


def test_duplicado():
    q, m = nova()
    assert q.add(ev(1)) is True
    assert q.add(ev(1)) is False
    assert m.snapshot()["duplicadas"] == 1


def test_fila_cheia_normal_e_descartado():
    q, m = nova()
    for i in range(3):
        q.add(ev(i))
    assert q.add(ev(99)) is False
    assert m.snapshot()["descartadas"] == 1


def test_fila_cheia_critico_expulsa_normal_mais_antigo():
    q, m = nova()
    for i in range(3):
        q.add(ev(i))
    assert q.add(ev(99, "CRITICAL_ALERT")) is True
    ids = [q.get(0.1)["event_id"] for _ in range(3)]
    assert ids == ["evt-99", "evt-1", "evt-2"]  # evt-0 foi expulso


def test_critico_nao_entra_se_so_tem_criticos():
    q, _ = nova()
    for i in range(3):
        q.add(ev(i, "CRITICAL_ALERT"))
    assert q.add(ev(99, "CRITICAL_ALERT")) is False


def test_close_esvazia_e_rejeita():
    q, _ = nova()
    q.add(ev(1))
    q.close()
    assert q.add(ev(2)) is False
    assert q.get(0.1)["event_id"] == "evt-1"
    assert q.get(0.1) is None
    assert q.esvaziada


# ---------- estados PENDENTE / ENTREGUE ----------
def test_repeticao_de_pendente_nao_entra_de_novo():
    q, _ = nova()
    assert q.admitir(ev(1)) == ACEITO
    assert q.admitir(ev(1)) == DUPLICADO_PENDENTE
    assert q.size() == 1


def test_em_publicacao_continua_pendente():
    q, _ = nova()
    q.add(ev(1))
    q.get(0.1)  # saiu da fila, mas ainda nao foi confirmado
    assert q.admitir(ev(1)) == DUPLICADO_PENDENTE


def test_repeticao_de_entregue_vira_duplicado_entregue():
    q, _ = nova()
    q.add(ev(1))
    entregar(q)
    assert q.admitir(ev(1)) == DUPLICADO_ENTREGUE
    assert q.size() == 0


def test_janela_de_entregues_limitada():
    q, _ = nova(max_size=10, max_vistos=2)
    for i in (1, 2, 3):
        q.add(ev(i))
        entregar(q)
    assert q.add(ev(1)) is True  # evt-1 saiu da janela de ENTREGUE
    assert q.admitir(ev(3)) == DUPLICADO_ENTREGUE  # evt-3 ainda esta


def test_devolver_mantem_pendente_e_volta_na_frente():
    q, _ = nova()
    q.add(ev(1)); q.add(ev(2))
    primeiro = q.get(0.1)
    q.devolver(primeiro)  # publicacao falhou
    assert q.admitir(ev(1)) == DUPLICADO_PENDENTE
    assert q.get(0.1)["event_id"] == "evt-1"  # continua o mais antigo da prioridade


def test_devolver_respeita_prioridade():
    q, _ = nova()
    q.add(ev(1)); q.add(ev(2, "CRITICAL_ALERT"))
    normal = q.get(0.1)  # na verdade e o critico
    assert normal["event_id"] == "evt-2"
    q.devolver(normal)
    assert q.get(0.1)["event_id"] == "evt-2"


def test_expulso_libera_o_id():
    q, _ = nova()
    for i in range(3):
        q.add(ev(i))
    q.add(ev(99, "CRITICAL_ALERT"))  # expulsa evt-0
    assert q.admitir(ev(0)) == CHEIA  # nao e "duplicado": o id foi liberado
    entregar(q)  # abre uma vaga
    assert q.admitir(ev(0)) == ACEITO  # o produtor reenviou e agora entra
