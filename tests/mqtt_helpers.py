"""Apoio dos testes que precisam de um broker de verdade (pulados se nao houver)."""
import os
import re
import sys
import threading
import time
from pathlib import Path

import paho.mqtt.client as mqtt
import pytest

RAIZ = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(RAIZ / "mosquitto"))
sys.path.insert(0, str(RAIZ / "tools"))


def endpoint(var="MQTT_TEST_ENDPOINT"):
    """host:porta de um proxy (ou broker) de teste; sem a variavel o teste e pulado."""
    valor = os.getenv(var)
    if not valor:
        pytest.skip(f"defina {var}=host:porta (veja mosquitto/README.md)")
    host, _, porta = valor.partition(":")
    return host, int(porta or 1883)


def senha(usuario):
    var = "CRED_" + re.sub(r"\W", "_", usuario).upper()
    if os.getenv(var):
        return os.environ[var]
    arq = RAIZ / "mosquitto" / "credenciais.env"
    if arq.exists():
        for linha in arq.read_text().splitlines():
            if linha.startswith(var + "="):
                return linha.split("=", 1)[1]
    pytest.skip(f"sem senha para {usuario} (rode mosquitto/gerar_credenciais.py)")


class Cliente:
    """Cliente MQTT v3.1.1 que guarda tudo o que recebe e o resultado das assinaturas."""

    def __init__(self, usuario, ep, client_id=None, clean=True, senha_=None):
        self.recebidas = []
        self.suback = {}
        self.conectou = threading.Event()
        self.rc_conexao = None
        self.sessao_antiga = None
        self._c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=client_id or "", clean_session=clean)
        if usuario:
            self._c.username_pw_set(usuario, senha_ if senha_ is not None else senha(usuario))
        self._c.on_connect = self._on_connect
        self._c.on_subscribe = lambda c, u, mid, rcs, p: self.suback.__setitem__(mid, [rc.value for rc in rcs])
        self._c.on_message = lambda c, u, m: self.recebidas.append((m.topic, m.payload.decode()))
        self._c.connect(*ep, keepalive=15)
        self._c.loop_start()
        self.conectou.wait(5)

    def _on_connect(self, c, u, flags, rc, p):
        self.rc_conexao = rc
        self.sessao_antiga = flags.session_present
        self.conectou.set()

    @property
    def conectado(self):
        return self.conectou.is_set() and not self.rc_conexao.is_failure

    def assinar(self, filtro, qos=1):
        _, mid = self._c.subscribe(filtro, qos)
        fim = time.time() + 5
        while mid not in self.suback and time.time() < fim:
            time.sleep(0.05)
        return self.suback.get(mid)  # 0/1/2 = concedido, 128 = negado

    def publicar(self, topico, payload="{}", qos=1):
        info = self._c.publish(topico, payload, qos=qos)
        info.wait_for_publish(timeout=5)

    def esperar(self, topico, timeout=5):
        fim = time.time() + timeout
        while time.time() < fim:
            achadas = [p for t, p in self.recebidas if t == topico]
            if achadas:
                return achadas
            time.sleep(0.05)
        return []

    def contar(self, topico):
        return sum(1 for t, _ in self.recebidas if t == topico)

    def fechar(self):
        self._c.disconnect()
        self._c.loop_stop()
