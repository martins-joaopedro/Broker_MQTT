"""Testes do contrato de filas por grupo (sem EMQX: usa um barramento MQTT simulado em memória).

Liga de verdade: Sensor (sensores.py) -> Broker/G2 de cada região (broker.py) -> grupos
(subscriber.py), só trocando o paho por um barramento falso que respeita os filtros + e #.
Depende de events.py, event_queue.py e metrics.py do repositório.

Rodar:  python -m pytest test_filas_grupos.py
"""
import contextlib
import io
import json
import os
import signal
import sys
import threading
import time
import types

import topics

REGIOES = ("norte", "sul", "centro")
PORTAS = {1883: "norte", 1884: "sul", 1885: "centro"}


# ---------------------------------------------------------------- paho falso
class Barramento:
    """Um 'cluster EMQX' por região: entrega cada publicação aos clientes cujo filtro casa."""

    def __init__(self):
        self.lock = threading.Lock()
        self.assinaturas = []   # (cliente, filtro)
        self.publicados = []    # tópicos publicados

    def assinar(self, cliente, filtro):
        with self.lock:
            self.assinaturas.append((cliente, filtro))

    def remover(self, cliente):
        with self.lock:
            self.assinaturas = [(c, f) for c, f in self.assinaturas if c is not cliente]

    def publicar(self, topico, payload):
        corpo = payload.encode() if isinstance(payload, str) else payload
        with self.lock:
            self.publicados.append(topico)
            alvos = {c for c, f in self.assinaturas if topics.casa(f, topico)}
        msg = types.SimpleNamespace(topic=topico, payload=corpo, qos=1, mid=1)
        for c in alvos:
            if c.on_message:
                c.on_message(c, c._userdata, msg)


BARRAMENTOS = {r: Barramento() for r in REGIOES}


def regiao_de(host, porta):
    return host.removeprefix("haproxy-") if host.startswith("haproxy-") else PORTAS[porta]


class Info:
    rc = 0

    def wait_for_publish(self, timeout=None):
        pass

    def is_published(self):
        return True


class ClienteFalso:
    def __init__(self, *a, client_id="", userdata=None, **k):
        self.client_id, self._userdata = client_id, userdata
        self.on_connect = self.on_message = self.on_disconnect = None
        self.regiao, self.ativo = None, False

    def reconnect_delay_set(self, *a, **k):
        pass

    def connect(self, host, porta=1883, keepalive=60):
        self.regiao = regiao_de(host, porta)

    connect_async = connect

    def loop_start(self):
        self.ativo = True
        if self.on_connect:
            self.on_connect(self, self._userdata, {}, types.SimpleNamespace(is_failure=False), None)

    def loop_stop(self):
        pass

    def disconnect(self):
        self.ativo = False
        BARRAMENTOS[self.regiao].remover(self)

    def is_connected(self):
        return self.ativo

    def subscribe(self, topico, qos=0):
        itens = topico if isinstance(topico, list) else [(topico, qos)]
        for filtro, _ in itens:
            BARRAMENTOS[self.regiao].assinar(self, filtro)
        return 0, 1

    def publish(self, topico, payload, qos=0, retain=False):
        BARRAMENTOS[self.regiao].publicar(topico, payload)
        return Info()


_mqtt = types.ModuleType("paho.mqtt.client")
_mqtt.Client = ClienteFalso
_mqtt.CallbackAPIVersion = types.SimpleNamespace(VERSION2=2)
_mqtt.MQTT_ERR_SUCCESS = 0
sys.modules.update({"paho": types.ModuleType("paho"), "paho.mqtt": types.ModuleType("paho.mqtt"),
                    "paho.mqtt.client": _mqtt})
signal.signal = lambda *a, **k: None   # Broker.run roda em thread de teste

import broker    # noqa: E402
import config    # noqa: E402
import sensores  # noqa: E402
import subscriber  # noqa: E402


# ---------------------------------------------------------------- utilitários
def espera(cond, limite=4.0):
    fim = time.monotonic() + limite
    while time.monotonic() < fim:
        if cond():
            return True
        time.sleep(0.02)
    return False


def evento(i, status, zona="sul"):
    return {"event_id": f"evt-t-{i}", "sensor_id": "s1", "zone_id": f"zona-{zona}-jf",
            "metric_type": "river_level_cm", "value": 1.0, "unit": "cm",
            "timestamp": 1, "status": status}


# ---------------------------------------------------------------- testes de contrato
def test_classificar_cada_fila():
    esperado = {
        "entrega/zona-sul-jf/telemetry/river_level_cm": "entrega_telemetria",
        "entrega/zona-sul-jf/alerts/critical": "entrega_alerta",
        "city/zona-sul-jf/telemetry/river_level_cm": "entrada_telemetria",
        "city/zona-sul-jf/alerts/critical": "entrada_alerta",
        "city/zona-sul-jf/sensors/s1/status": "status_sensor",
        "city/zona-sul-jf/actuators/sirene-1": "comando_atuador",
        "city/zona-sul-jf/actuators/sirene-1/status": "status_atuador",
        "city/zona-sul-jf/dead-letter/invalido": "dead_letter",
        "smartcity/zona-sul-jf/river_level_cm": "desconhecido",
    }
    for topico, tipo in esperado.items():
        assert topics.classificar(topico)[0] == tipo, topico


def test_g2_nao_assina_nada_alem_da_entrada():
    """Sem laço: a saída do G2 e as filas de atuador/falha não casam com os filtros do G2."""
    fora = ["entrega/zona-sul-jf/telemetry/river_level_cm", "entrega/zona-sul-jf/alerts/critical",
            "city/zona-sul-jf/actuators/sirene-1", "city/zona-sul-jf/actuators/sirene-1/status",
            "city/zona-sul-jf/sensors/s1/status", "city/zona-sul-jf/dead-letter/invalido"]
    for t in fora:
        assert not any(topics.casa(f, t) for f in topics.FILTROS_ENTRADA_G2), t
    dentro = ["city/zona-norte-jf/telemetry/river_level_cm", "city/zona-sul-jf/alerts/critical"]
    for t in dentro:
        assert any(topics.casa(f, t) for f in topics.FILTROS_ENTRADA_G2), t


def test_config_do_g2_usa_os_filtros_do_contrato():
    for var in ("MQTT_SUB_TOPIC", "MQTT_SUB_TOPICS"):
        os.environ.pop(var, None)
    os.environ.update(NODE_ID="node-x", ZONE_ID="x")
    assert config.Config().sub_topics == list(topics.FILTROS_ENTRADA_G2)


def test_cada_fila_tem_dono_no_perfil_certo():
    def quem(topico):
        return {g for g, p in topics.PERFIS.items() if any(topics.casa(f, topico) for f, _ in p["assina"])}
    assert quem("entrega/z/telemetry/m") == {"G3", "G7"}
    assert quem("entrega/z/alerts/critical") == {"G3", "G7", "G8"}
    assert quem("city/z/sensors/s/status") == {"G7", "G8"}
    assert quem("city/z/actuators/a") == {"ATUADOR"}
    assert quem("city/z/actuators/a/status") == {"G7", "G8"}
    assert quem("city/z/dead-letter/invalido") == {"G8"}


# ---------------------------------------------------------------- ponta a ponta
def test_ponta_a_ponta_filas_por_grupo():
    saida = io.StringIO()
    with contextlib.redirect_stdout(saida):
        brokers = {}
        for z in REGIOES:
            os.environ.update(NODE_ID=f"node-{z}", ZONE_ID=z, MQTT_HOST=f"haproxy-{z}", DELIVERY_DELAY="0")
            os.environ.pop("MQTT_SUB_TOPIC", None)
            os.environ.pop("MQTT_SUB_TOPICS", None)
            b = broker.Broker(config.Config())
            t = threading.Thread(target=b.run, daemon=True)
            t.start()
            brokers[z] = (b, t)
        assert espera(lambda: all(BARRAMENTOS[z].assinaturas for z in REGIOES))

        consumidores = subscriber.criar_consumidores(["G3", "G7", "G8", "ATUADOR"])
        clientes = [subscriber.criar_cliente(c, r, f"haproxy-{r}", 1883) for c in consumidores for r in REGIOES]
        por_nome = {c.nome: c for c in consumidores}

        # 1) sensor do sul publica telemetria e um alerta crítico no broker de casa
        s_sul = sensores.Sensor("sul", 1, 1.0, 1, externo=True)
        assert s_sul.publicar(evento(1, "NORMAL")) == "sul"
        assert s_sul.publicar(evento(2, "CRITICAL_ALERT")) == "sul"

        # 2) failover: sensor do norte publica no broker do sul (o G2-sul aceita qualquer zona)
        s_norte = sensores.Sensor("norte", 1, 1.0, 1, externo=True)
        s_norte.brokers = s_norte.brokers[1:] + s_norte.brokers[:1]       # sul passa a ser o primeiro
        assert s_norte.publicar(evento(3, "NORMAL", "norte")) == "sul"

        # 3) mesmo evento chegando por duas regiões (reenvio/failover): deve contar como duplicado
        for z in ("sul", "norte"):
            BARRAMENTOS[z].publicar(topics.entrada_telemetria("zona-sul-jf", "river_level_cm"),
                                    json.dumps(evento(4, "NORMAL")))

        # 4) filas de atuador e de falha (publicadas direto: ainda não há G7/G2 produzindo)
        BARRAMENTOS["sul"].publicar(topics.sensor_status("zona-sul-jf", "s1"), '{"status": "OFFLINE"}')
        BARRAMENTOS["sul"].publicar(topics.atuador_comando("zona-sul-jf", "sirene-1"), '{"cmd": "ligar"}')
        BARRAMENTOS["sul"].publicar(topics.atuador_status("zona-sul-jf", "sirene-1"), '{"estado": "ligada"}')
        BARRAMENTOS["sul"].publicar(topics.dead_letter("zona-sul-jf", "invalido"), '{"motivo": "lixo"}')

        g3 = por_nome["G3"]
        assert espera(lambda: g3.por_tipo["entrega_telemetria"] >= 4 and g3.por_tipo["entrega_alerta"] >= 1)
        time.sleep(0.2)

        for c in clientes:
            c.disconnect()
        for b, t in brokers.values():
            b._on_signal(None, None)
        for b, t in brokers.values():
            t.join(timeout=10)

    g3, g7, g8, at = (por_nome[n] for n in ("G3", "G7", "G8", "ATUADOR"))

    # Os G2 só viram mensagens de entrada: status, comando, dead-letter e a própria saída não chegam a eles
    for z in REGIOES:
        m = brokers[z][0].metrics.snapshot()
        assert m["invalidas"] == 0, (z, m)

    # G3 guarda tudo que o G2 entrega (4 chegadas de telemetria: 1 é repetida) e o alerta
    assert g3.por_tipo["entrega_telemetria"] == 4 and g3.por_tipo["entrega_alerta"] == 1
    assert g3.stats["recebidas"] == 4 and g3.stats["duplicadas"] == 1
    assert not (g3.por_tipo["status_sensor"] or g3.por_tipo["comando_atuador"] or g3.por_tipo["dead_letter"])

    # G7: o mesmo do G3 + estado de sensor e de atuador, mas NÃO o comando do atuador
    assert g7.por_tipo["entrega_telemetria"] == 4 and g7.por_tipo["entrega_alerta"] == 1
    assert g7.por_tipo["status_sensor"] == 1 and g7.por_tipo["status_atuador"] == 1
    assert not (g7.por_tipo["comando_atuador"] or g7.por_tipo["dead_letter"])

    # G8: só alerta, estado dos componentes e dead-letter (nada de telemetria)
    assert g8.por_tipo["entrega_alerta"] == 1 and g8.por_tipo["status_sensor"] == 1
    assert g8.por_tipo["status_atuador"] == 1 and g8.por_tipo["dead_letter"] == 1
    assert not (g8.por_tipo["entrega_telemetria"] or g8.por_tipo["comando_atuador"])

    # Atuador: só o comando
    assert at.por_tipo["comando_atuador"] == 1
    assert sum(at.por_tipo.values()) == 1

    # Failover: o evento da zona norte, publicado no sul, chegou com a zona certa no tópico
    assert g3.por_zona["zona-norte-jf"] == 1

    # O crítico saiu pela fila de alertas, não pela de telemetria
    assert not any(t.endswith("evt-t-2") for t in BARRAMENTOS["sul"].publicados)
    assert "entrega/zona-sul-jf/alerts/critical" in BARRAMENTOS["sul"].publicados
    # G2 só publicou em entrega/ (não gerou tráfego nas filas de atuador/falha/entrada)
    emitidos = [t for t in BARRAMENTOS["sul"].publicados if t.startswith("entrega/")]
    assert emitidos and all(t.startswith("entrega/zona-") for t in emitidos)