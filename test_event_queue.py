from event_queue import EventQueue
from metrics import Metrics


def ev(i, status="NORMAL"):
    return {"event_id": f"evt-{i}", "status": status}


def nova(max_size=3, max_vistos=100):
    m = Metrics()
    return EventQueue(max_size, max_vistos, m), m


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


def test_vistos_limitado():
    q, _ = nova(max_size=10, max_vistos=2)
    q.add(ev(1)); q.add(ev(2)); q.add(ev(3))
    assert q.add(ev(1)) is True  # evt-1 já foi esquecido


def test_close_esvazia_e_rejeita():
    q, _ = nova()
    q.add(ev(1))
    q.close()
    assert q.add(ev(2)) is False
    assert q.get(0.1)["event_id"] == "evt-1"
    assert q.get(0.1) is None
    assert q.esvaziada
