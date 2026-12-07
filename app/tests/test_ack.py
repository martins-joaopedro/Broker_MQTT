"""T7 e parte do T6: ACK de aplicacao, reenvio e devolucao a fila. Sem rede (cliente MQTT falso)."""
import json
import threading
import time

import pytest

from aaaaa.broker.broker import Broker
from aaaaa.broker.config import Config
from aaaaa.broker.events import evento_valido

TOPICO = "city/norte/telemetry/river_level_cm"


class Msg:
    def __init__(self, topico, corpo):
        self.topic = topico
        self.payload = corpo if isinstance(corpo, bytes) else json.dumps(corpo).encode()


class Info:
    def __init__(self, ok):
        self.ok = ok

    def wait_for_publish(self, timeout=None):
        pass

    def is_published(self):
        return self.ok


class FakeClient:
    def __init__(self):
        self.publicadas = []  # (topico, corpo, qos)
        self.conectado = True
        self.aceita = True  # False = o PUBACK nunca chega

    def is_connected(self):
        return self.conectado

    def publish(self, topico, payload, qos=0):
        self.publicadas.append((topico, json.loads(payload), qos))
        return Info(self.aceita)


def evento(i=1, status="NORMAL", **extra):
    base = {
        "event_id": f"evt-{i}", "sensor_id": "sensor-rio-norte-1", "zone_id": "zona-norte-jf",
        "metric_type": "river_level_cm", "value": 100.0, "unit": "cm", "timestamp": 1,
        "status": status, "vector_clock": {"fog_node_norte": i},
    }
    base.update(extra)
    return base


@pytest.fixture
def criar(monkeypatch):
    def _criar(**env):
        monkeypatch.setenv("ZONE_ID", "norte")
        for k, v in env.items():
            monkeypatch.setenv(k, str(v))
        b = Broker(Config())
        b.cfg.delivery_delay = 0
        b.cfg.backoff_min, b.cfg.backoff_max = 0.01, 0.02
        b.client = FakeClient()
        return b
    return _criar


@pytest.fixture
def b(criar):
    return criar()


def chegou(b, corpo, topico=TOPICO):
    b._on_message(None, None, Msg(topico, corpo))


def acks(b):
    return [(t, p) for t, p, _ in b.client.publicadas if t.startswith("ack/")]


def entregas(b):
    return [(t, p) for t, p, _ in b.client.publicadas if t.startswith("entrega/")]


def drenar(b):
    while (e := b.fila.get(0.01)) is not None:
        b._publicar(e)


# ---------- DELIVERED ----------
def test_ack_so_sai_depois_da_entrega(b):
    chegou(b, evento(1))
    assert acks(b) == []  # aceito, ainda na fila: nada de ACK
    drenar(b)
    assert [t for t, _ in entregas(b)] == ["entrega/norte/river_level_cm"]
    (topico, corpo), = acks(b)
    assert topico == "ack/norte/sensor-rio-norte-1"
    assert corpo == {"event_id": "evt-1", "status": "DELIVERED", "reason": None}


def test_entrega_preserva_o_evento_inclusive_vector_clock(b):
    original = evento(1)
    chegou(b, original)
    drenar(b)
    assert entregas(b)[0][1] == original


def test_um_ack_por_evento_aceito_e_em_ordem_de_prioridade(b):
    chegou(b, evento(1, "NORMAL"))
    chegou(b, evento(2, "WARNING"))
    chegou(b, evento(3, "CRITICAL_ALERT"))
    drenar(b)
    assert [p["event_id"] for _, p in acks(b)] == ["evt-3", "evt-2", "evt-1"]
    assert {p["status"] for _, p in acks(b)} == {"DELIVERED"}


# ---------- falha na publicacao ----------
def test_sem_puback_nao_ha_ack_e_o_evento_volta(b):
    chegou(b, evento(1))
    e = b.fila.get(0.1)
    b.client.aceita = False
    assert b._publicar(e) is False
    b.fila.devolver(e)
    assert acks(b) == []
    assert b.fila.size() == 1


def test_reenvio_do_produtor_enquanto_pendente_nao_gera_ack_nem_copia(b):
    chegou(b, evento(1))
    e = b.fila.get(0.1)
    b.client.aceita = False
    b._publicar(e)
    b.fila.devolver(e)

    chegou(b, evento(1))  # o produtor nao recebeu ACK e reenviou
    assert b.fila.size() == 1 and acks(b) == []

    b.client.aceita = True
    drenar(b)
    assert [p["status"] for _, p in acks(b)] == ["DELIVERED"]  # um ACK so, do original


def test_sem_conexao_nem_tenta_publicar(b):
    chegou(b, evento(1))
    b.client.conectado = False
    assert b._publicar(b.fila.get(0.1)) is False
    assert b.client.publicadas == []


# ---------- DUPLICATE ----------
def test_repeticao_de_entregue_vira_duplicate(b):
    chegou(b, evento(1))
    drenar(b)
    chegou(b, evento(1))  # ACK perdido: o produtor reenvia
    assert [p["status"] for _, p in acks(b)] == ["DELIVERED", "DUPLICATE"]
    assert len(entregas(b)) == 1  # nao entregou de novo
    assert b.fila.size() == 0


# ---------- REJECTED ----------
def test_campo_faltando_vira_rejected(b):
    ruim = evento(1)
    del ruim["value"]
    chegou(b, ruim)
    (topico, corpo), = acks(b)
    assert topico == "ack/norte/sensor-rio-norte-1"
    assert corpo["status"] == "REJECTED" and corpo["event_id"] == "evt-1" and corpo["reason"]
    assert b.fila.size() == 0
    assert b.metrics.snapshot()["invalidas"] == 1


def test_status_desconhecido_vira_rejected(b):
    chegou(b, evento(1, "INVENTADO"))
    assert [p["status"] for _, p in acks(b)] == ["REJECTED"]


def test_metric_type_com_barra_nao_escolhe_o_topico_de_saida(b):
    chegou(b, evento(1, metric_type="x/../../alerts"))
    assert [p["status"] for _, p in acks(b)] == ["REJECTED"]
    assert entregas(b) == [] and b.fila.size() == 0


def test_sem_como_identificar_o_sensor_nao_ha_ack(b):
    chegou(b, b"{isto nao e json")
    chegou(b, evento(1, sensor_id="a/b"))  # sensor_id nao pode virar parte do topico do ACK
    assert b.client.publicadas == []
    assert b.metrics.snapshot()["invalidas"] == 2


def test_evento_valido_aceita_o_contrato_do_readme():
    assert evento_valido(evento(1))
    assert not evento_valido(["lista"])
    assert not evento_valido(evento(1, status=["x"]))  # nao quebra com tipo estranho


# ---------- fila cheia / desligamento ----------
def test_fila_cheia_descarta_sem_ack(criar):
    b = criar(MAX_FILA=1)
    chegou(b, evento(1))
    chegou(b, evento(2))
    assert b.fila.size() == 1
    assert acks(b) == []  # o produtor reenvia o evt-2 depois
    assert b.metrics.snapshot()["descartadas"] == 1


def test_desligando_ignora_sem_ack(b):
    b._parar.set()
    chegou(b, evento(1))
    assert b.fila.size() == 0 and b.client.publicadas == []


# ---------- laco de entrega (thread) ----------
def test_laco_insiste_com_backoff_e_entrega_quando_o_broker_volta(b):
    b.client.aceita = False
    chegou(b, evento(1))
    t = threading.Thread(target=b._entregar, daemon=True)
    t.start()
    time.sleep(0.2)
    assert acks(b) == []  # sem PUBACK, sem ACK

    b.client.aceita = True
    for _ in range(100):
        if acks(b):
            break
        time.sleep(0.05)
    b.fila.close()
    t.join(2)

    assert not t.is_alive()
    assert [p["status"] for _, p in acks(b)] == ["DELIVERED"]
    assert b.metrics.snapshot()["devolvidas"] >= 1


def test_laco_nao_gira_em_falso_durante_o_desligamento(b):
    b.client.aceita = False
    chegou(b, evento(1))
    b._parar.set()
    b.fila.close()
    t = threading.Thread(target=b._entregar, daemon=True)
    t.start()
    t.join(2)
    assert not t.is_alive()  # desistiu: o produtor reenvia
    assert acks(b) == []
