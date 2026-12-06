"""T4: usuario sem permissao e recusado.

Parte 1 (offline): confere a politica gerada, com um casador de topicos MQTT.
Parte 2 (ao vivo, pulada sem broker): confere o que o Mosquitto realmente faz.
No MQTT 3.1.1 um PUBLISH negado recebe PUBACK normal e e descartado em silencio,
por isso o teste ao vivo confirma a negacao por um observador que NAO recebe nada.
"""
import time

import pytest

from gerar_credenciais import gerar_acl, usuarios
from mqtt_helpers import Cliente, endpoint, senha

U = usuarios(sensores=2, atuadores=1)


def casa(filtro, topico):
    """Casamento MQTT: '+' um nivel, '#' o resto."""
    f, t = filtro.split("/"), topico.split("/")
    for i, parte in enumerate(f):
        if parte == "#":
            return True
        if i >= len(t) or (parte != "+" and parte != t[i]):
            return False
    return len(f) == len(t)


def permitido(usuario, acao, topico):
    regras = U.get(usuario)
    if regras is None:
        return False
    return any(p == acao and (f == topico or casa(f, topico)) for p, f in regras)


# ---------------------------------------------------------------- offline
@pytest.mark.parametrize("usuario,acao,topico,esperado", [
    ("sensor-rio-norte-1", "write", "city/norte/telemetry/river_level_cm", True),
    ("sensor-rio-norte-1", "write", "city/norte/alerts/critical", True),
    ("sensor-rio-norte-1", "write", "city/norte/status/sensor-rio-norte-1", True),
    ("sensor-rio-norte-1", "write", "city/sul/telemetry/river_level_cm", False),      # outra zona
    ("sensor-rio-norte-1", "write", "city/norte/status/sensor-rio-norte-2", False),   # status de outro sensor
    ("sensor-rio-norte-1", "write", "entrega/norte/river_level_cm", False),           # nao fura a saida
    ("sensor-rio-norte-1", "write", "ack/norte/sensor-rio-norte-1", False),           # nao forja ACK
    ("sensor-rio-norte-1", "read", "ack/norte/sensor-rio-norte-1", True),
    ("sensor-rio-norte-1", "read", "ack/norte/sensor-rio-norte-2", False),            # nao le ACK alheio
    ("g2-norte", "write", "entrega/norte/river_level_cm", True),
    ("g2-norte", "write", "city/norte/telemetry/x", False),                           # entrada e so de leitura
    ("g2-norte", "read", "city/norte/telemetry/+", True),
    ("g2-norte", "read", "city/#", False),                                            # nunca city/#
    ("consumidor-g3", "read", "entrega/#", True),
    ("consumidor-g3", "write", "entrega/norte/x", False),
    ("consumidor-g8", "write", "city/norte/actuators/sirene-norte-1", False),
    ("consumidor-g7", "write", "city/norte/actuators/sirene-norte-1", True),
    ("consumidor-g7", "write", "city/norte/actuators/sirene-norte-1/ack", False),     # nao forja ACK de atuador
    ("consumidor-g7", "read", "city/+/actuators/+/ack", True),
    ("atuador-sirene-norte-1", "read", "city/norte/actuators/sirene-norte-1", True),
    ("atuador-sirene-norte-1", "write", "city/norte/actuators/sirene-norte-1/ack", True),
    ("atuador-sirene-norte-1", "read", "city/sul/actuators/sirene-sul-1", False),
    ("bridge", "write", "dlq/norte/invalid", False),                                  # so os 3 topicos da bridge
    ("bridge", "write", "entrega/norte/x", True),
    ("healthcheck", "read", "$SYS/broker/uptime", True),
    ("healthcheck", "read", "entrega/#", False),
    ("usuario-inexistente", "read", "entrega/#", False),
])
def test_politica(usuario, acao, topico, esperado):
    assert permitido(usuario, acao, topico) is esperado


def test_acl_sem_regra_global():
    """Regra 'topic' antes do primeiro 'user' valeria para todos (inclusive anonimos)."""
    linhas = [l for l in gerar_acl(U).splitlines() if l and not l.startswith("#")]
    assert linhas[0].startswith("user ")
    assert not any(l.startswith("pattern ") for l in linhas)


# ---------------------------------------------------------------- ao vivo
def test_anonimo_recusado():
    c = Cliente(None, endpoint(), client_id="anon-teste")
    assert not c.conectado
    c.fechar()


def test_senha_errada_recusada():
    c = Cliente("consumidor-g3", endpoint(), client_id="senha-errada", senha_="errada")
    assert not c.conectado
    c.fechar()


def test_assinatura_fora_da_acl_nao_recebe_nada():
    """O Mosquitto 2.0 pode aceitar o SUBSCRIBE (SUBACK 1); a ACL barra a ENTREGA."""
    ep = endpoint()
    espiao = Cliente("consumidor-g3", ep, client_id="acl-espiao-g3")
    assert espiao.conectado
    espiao.assinar("city/#")                      # pode voltar 1 (aceito) ou 128 (negado)

    g2 = Cliente("g2-norte", ep, client_id="acl-g2-controle")
    assert g2.assinar("city/norte/telemetry/+") == [1]
    sensor = Cliente("sensor-rio-norte-1", ep, client_id="acl-sensor-espiao")
    sensor.publicar("city/norte/telemetry/river_level_cm", '{"event_id":"espiao"}')

    assert g2.esperar("city/norte/telemetry/river_level_cm")   # controle: a mensagem existiu
    time.sleep(1)
    assert espiao.contar("city/norte/telemetry/river_level_cm") == 0
    for c in (espiao, g2, sensor):
        c.fechar()
        
def test_publicacao_negada_nao_chega():
    ep = endpoint()
    obs = Cliente("consumidor-g8", ep, client_id="acl-obs-g8")
    assert obs.assinar("entrega/#") == [1]
    intruso = Cliente("consumidor-g3", ep, client_id="acl-intruso-g3")
    intruso.publicar("entrega/norte/negado", '{"event_id":"x"}')   # PUBACK vem, mensagem e descartada
    g2 = Cliente("g2-norte", ep, client_id="acl-g2-norte-teste")
    g2.publicar("entrega/norte/permitido", '{"event_id":"y"}')      # controle
    assert obs.esperar("entrega/norte/permitido")
    time.sleep(1)
    assert obs.contar("entrega/norte/negado") == 0
    for c in (obs, intruso, g2):
        c.fechar()


def test_sensor_nao_escreve_em_outra_zona():
    ep = endpoint()
    obs = Cliente("g2-sul", ep, client_id="acl-obs-g2sul")
    assert obs.assinar("city/sul/telemetry/+") == [1]
    norte = Cliente("sensor-rio-norte-1", ep, client_id="acl-sensor-norte")
    norte.publicar("city/sul/telemetry/river_level_cm", '{"event_id":"a"}')
    sul = Cliente("sensor-rio-sul-1", ep, client_id="acl-sensor-sul")
    sul.publicar("city/sul/telemetry/river_level_cm", '{"event_id":"b"}')
    assert obs.esperar("city/sul/telemetry/river_level_cm")
    time.sleep(1)
    assert [p for t, p in obs.recebidas] == ['{"event_id":"b"}']
    for c in (obs, norte, sul):
        c.fechar()
