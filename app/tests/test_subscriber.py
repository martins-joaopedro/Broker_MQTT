"""Logica do consumidor (sem rede): deduplicacao por event_id e idempotencia do atuador."""
import json

from subscriber import Consumidor, PERFIS, parse_endpoints


def ev(i):
    return json.dumps({"event_id": f"evt-{i}", "status": "NORMAL"})


def test_duplicado_por_event_id():
    c = Consumidor("g3", "norte")
    c.processar("entrega/norte/river_level_cm", ev(1))
    c.processar("entrega/norte/river_level_cm", ev(1))      # reentrega QoS 1 / failover
    assert c.stats["recebidas"] == 1 and c.stats["duplicadas"] == 1


def test_invalida_nao_derruba():
    c = Consumidor("g3", "norte")
    assert c.processar("entrega/norte/x", b"{nao json") == []
    assert c.processar("entrega/norte/x", json.dumps({"sem": "event_id"})) == []
    assert c.stats["invalidas"] == 2


def test_janela_de_vistos_limitada():
    c = Consumidor("g3", "norte", max_vistos=2)
    for i in (1, 2, 3):
        c.processar("entrega/norte/x", ev(i))
    c.processar("entrega/norte/x", ev(1))                    # ja foi esquecido
    assert c.stats["recebidas"] == 4


def test_conta_por_zona():
    c = Consumidor("g8", "norte")
    c.processar("entrega/sul/x", ev(1))
    c.processar("entrega/norte/x", ev(2))
    assert dict(c.por_zona) == {"sul": 1, "norte": 1}


def test_atuador_confirma_sempre_mas_executa_uma_vez(capsys):
    c = Consumidor("atuador", "norte")
    cmd = json.dumps({"command_id": "cmd-1", "action": "SIRENE_ON", "ts": 1})
    topico = "city/norte/actuators/sirene-norte-1"
    p1 = c.processar(topico, cmd)
    p2 = c.processar(topico, cmd)                            # comando repetido
    assert p1 == p2 == [(topico + "/ack", json.dumps({"command_id": "cmd-1", "state": "EXECUTED"}))]
    assert capsys.readouterr().out.count("EXECUTOU") == 1


def test_g7_deduplica_ack_do_atuador():
    c = Consumidor("g7", "norte")
    ack = json.dumps({"command_id": "cmd-1", "state": "EXECUTED"})
    c.processar("city/norte/actuators/sirene-norte-1/ack", ack)
    c.processar("city/norte/actuators/sirene-norte-1/ack", ack)
    assert c.stats["recebidas"] == 1 and c.stats["duplicadas"] == 1


def test_filtros_dos_perfis_sao_especificos():
    assert PERFIS["g3"]["filtros"] == ["entrega/#"]
    assert all(f not in ("#", "city/#") for p in PERFIS.values() for f in p["filtros"])


def test_endpoints():
    m = parse_endpoints(["norte", "sul"], ["sul=127.0.0.1:1884"])
    assert m == {"norte": ("mqtt-norte", 1883), "sul": ("127.0.0.1", 1884)}
