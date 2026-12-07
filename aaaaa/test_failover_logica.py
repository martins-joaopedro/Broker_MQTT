"""Testa a LÓGICA de testa_failover.py contra um ambiente simulado (sem Docker).

O ambiente falso modela: proxy que demora a marcar um broker como DOWN/UP, failback automático ou
não, sessão persistente (some no `kill`, sobrevive ao `stop`), bridge B->A e variantes defeituosas.
Se o teste de failover aprova um sistema quebrado, estes testes pegam.

Rodar:  python -m pytest test_failover_logica.py
"""
import json
import subprocess

import aaaaa.tests.testa_failover as tf


class AmbienteFalso:
    DETECTA_QUEDA = 5     # s até o proxy marcar um broker como DOWN
    DETECTA_VOLTA = 4     # s até o proxy marcar um broker como UP

    def __init__(self, failover=True, bridge=True, bridge_duplica=False, failback_auto=True,
                 buffer_escondido=False, a_nao_volta=False, conta_reserva=True):
        self.failover, self.bridge, self.bridge_duplica = failover, bridge, bridge_duplica
        self.failback_auto, self.buffer_escondido, self.a_nao_volta = failback_auto, buffer_escondido, a_nao_volta
        self.conta_reserva = conta_reserva    # False: o painel do proxy não contabiliza o tráfego do reserva
        self.t = 0.0
        self.up = {"a": True, "b": True}
        self.desde = {"a": 0.0, "b": 0.0}
        self.visto = {"a": "UP", "b": "UP"}
        self.stot = {"a": 0, "b": 0}
        self.ativo = "a"
        self.sessoes = {"a": {}, "b": {}}      # broker -> {cid: [mensagens]}
        self.pendentes_bridge = []
        self.restart_desligado = set()

    # --- tempo
    def agora(self):
        return self.t

    def dormir(self, s):
        self.t += s

    # --- visão do proxy
    def _atualiza(self):
        for b in ("a", "b"):
            if not self.up[b] and self.visto[b] == "UP" and self.t - self.desde[b] >= self.DETECTA_QUEDA:
                self.visto[b] = "DOWN"
            if self.up[b] and self.visto[b] == "DOWN" and self.t - self.desde[b] >= self.DETECTA_VOLTA:
                self.visto[b] = "UP"
        outro = "b" if self.ativo == "a" else "a"
        if self.visto[self.ativo] == "DOWN" and self.visto[outro] == "UP":
            self.ativo = outro
        if self.failback_auto and self.visto["a"] == "UP" and self.ativo == "b":
            self.ativo = "a"

    def stats(self):
        self._atualiza()
        return {b: {"status": self.visto[b], "bck": "0" if b == "a" else "1", "scur": 0, "stot": self.stot[b]}
                for b in ("a", "b")}

    def saudavel(self, c):
        if c == "proxy":
            return True
        if c == "a" and self.a_nao_volta and self.t > 1000:
            return False
        return self.up[c]

    def esperar_saudavel(self, c, limite):
        self.t += 2
        if c == "a" and self.a_nao_volta and not self.up["a"]:
            return False
        return self.saudavel(c)

    # --- tráfego
    def publicar(self, topico, payload, via="proxy", timeout=5):
        self._atualiza()
        if via in ("a", "b"):
            alvo = via
        else:
            alvo = self.ativo
            if not self.failover and alvo == "b":
                return self.buffer_escondido
        if not self.up[alvo]:
            return self.buffer_escondido and not any(self.up.values())
        if alvo == "a" or self.conta_reserva:
            self.stot[alvo] += 1
        if self.bridge and alvo == "b" and not self.up["a"]:
            self.pendentes_bridge.append(payload)
        return True

    def escutar(self, topico, alvo="proxy", janela=5, cid=None):
        if cid is None or not self.up.get(alvo, False):
            return []
        fila = self.sessoes[alvo].setdefault(cid, [])
        saida, fila[:] = list(fila), []
        return saida

    def ida_e_volta(self, topico, payload, via="proxy"):
        return self.publicar(topico, payload, via=via)

    # --- controle dos contêineres
    def matar(self, c):
        self.up[c] = False
        self.desde[c] = self.t
        self.sessoes[c] = {}                   # kill: a memória se perde

    def parar(self, c):
        self.up[c] = False
        self.desde[c] = self.t                 # stop: a sessão é gravada em disco (fica em self.sessoes)

    def iniciar(self, c):
        if c == "a" and self.a_nao_volta:
            return
        self.up[c] = True
        self.desde[c] = self.t
        if self.bridge and c == "a":
            for payload in self.pendentes_bridge:
                for fila in self.sessoes["a"].values():
                    fila.append(payload)
                    if self.bridge_duplica:
                        fila.append(payload)
            self.pendentes_bridge.clear()

    def sem_restart(self, c):
        self.restart_desligado.add(c)

    def restaurar(self):
        for c in ("a", "b"):
            self.up[c] = True


def rodar(**kw):
    bridge_no_teste = kw.pop("bridge_no_teste", True)
    amb = AmbienteFalso(**kw)
    return tf.executar(amb, rto_max=25, bridge=bridge_no_teste, relatorio=tf.Relatorio(imprimir=False))


def msgs(r, tipo):
    return [m for t, m in r.itens if t == tipo]


# ---------------------------------------------------------------- sistema saudável
def test_cenario_completo_passa():
    r = rodar()
    assert r.ok, msgs(r, "FALHOU")
    assert r.conta("PASSOU") >= 10 and r.conta("PULOU") == 0


def test_rto_fica_dentro_do_limite():
    r = rodar()
    rto = [m for m in msgs(r, "PASSOU") if "RTO" in m]
    assert rto and float(rto[0].split(" em ")[1].split("s")[0]) <= 25


def test_sem_bridge_o_passo_e_pulado():
    r = rodar(bridge_no_teste=False)
    assert r.ok and r.conta("PULOU") == 1


def test_failback_automatico_e_informado():
    r = rodar(failback_auto=True)
    assert any("FAILBACK AUTOMÁTICO" in m for m in msgs(r, "INFO"))


def test_sem_failback_e_informado():
    r = rodar(failback_auto=False)
    assert r.ok and any("sem failback" in m for m in msgs(r, "INFO"))


# ---------------------------------------------------------------- sistemas quebrados: o teste PRECISA reprovar
def test_reprova_se_o_proxy_nao_faz_failover():
    r = rodar(failover=False)
    assert not r.ok and any("não voltaram a publicar" in m for m in msgs(r, "FALHOU"))


def test_reprova_se_o_trafego_nao_aparece_no_reserva():
    r = rodar(conta_reserva=False)
    assert not r.ok and any("não aparece em B" in m for m in msgs(r, "FALHOU"))


def test_reprova_se_a_bridge_duplica_mensagens():
    r = rodar(bridge_duplica=True)
    assert not r.ok and any("duplicadas=" in m and "duplicadas=0" not in m for m in msgs(r, "FALHOU"))


def test_reprova_se_a_bridge_nao_encaminha():
    r = rodar(bridge=False)    # o teste liga a verificação, mas a bridge não existe
    assert not r.ok and any("chegaram 0/" in m for m in msgs(r, "FALHOU"))


def test_reprova_se_publicar_funciona_sem_nenhum_broker():
    r = rodar(buffer_escondido=True)
    assert not r.ok and any("buffer escondido" in m for m in msgs(r, "FALHOU"))


def test_reprova_se_o_principal_nao_volta():
    r = rodar(a_nao_volta=True)
    assert not r.ok and any("não voltou saudável" in m for m in msgs(r, "FALHOU"))


def test_aborta_se_algum_conteiner_nao_esta_saudavel():
    amb = AmbienteFalso()
    amb.up["b"] = False
    r = tf.executar(amb, relatorio=tf.Relatorio(imprimir=False))
    assert not r.ok and any("não saudáveis" in m for m in msgs(r, "FALHOU"))
    assert r.conta("PASSOU") == 0 or len(r.itens) <= 2   # parou logo no ponto de partida


# ---------------------------------------------------------------- CSV do HAProxy e comandos do Docker
CSV = """# pxname,svname,qcur,qmax,scur,smax,slim,stot,bin,bout,dreq,dresp,ereq,econ,eresp,wretr,wredis,status,weight,act,bck,chkfail
mqtt,FRONTEND,,,0,1,4096,5,0,0,0,0,0,,,,,OPEN,,,,
mqtt_g2,a,0,0,2,3,,7,0,0,,0,,0,0,0,0,UP,1,1,0,0
mqtt_g2,b,0,0,0,0,,2,0,0,,0,,0,0,0,0,DOWN,1,0,1,3
mqtt_g2,BACKEND,0,0,2,3,400,9,0,0,0,0,,0,0,0,0,UP,1,1,0,
"""


def test_parse_stats_usa_o_nome_das_colunas():
    s = tf.parse_stats_csv(CSV)
    assert s == {"a": {"status": "UP", "bck": "0", "scur": 2, "stot": 7},
                 "b": {"status": "DOWN", "bck": "1", "scur": 0, "stot": 2}}


def test_parse_stats_vazio():
    assert tf.parse_stats_csv("") == {}


def test_docker_monta_os_comandos(monkeypatch):
    chamadas = []

    def falso(cmd, **kw):
        chamadas.append(cmd)
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    monkeypatch.setattr(tf.subprocess, "run", falso)
    d = tf.Docker("sul", "tester", "segredo")
    d.publicar("t/x", '{"event_id":"1"}', via="proxy")
    d.matar("a")
    d.sem_restart("a")
    d.parar("b")
    cmds = [" ".join(c) for c in chamadas]
    assert cmds[0] == ('docker exec g2-tools-sul mosquitto_pub -h mqtt-g2 -p 1883 -u tester -P segredo '
                       '-t t/x -m {"event_id":"1"} -q 1')
    assert cmds[1] == "docker kill mosquitto-a-sul"
    assert cmds[2] == "docker update --restart=no mosquitto-a-sul"
    assert cmds[3] == "docker stop mosquitto-b-sul"


def test_docker_sem_credencial_nao_manda_u_p(monkeypatch):
    chamadas = []
    monkeypatch.setattr(tf.subprocess, "run", lambda cmd, **kw: chamadas.append(cmd) or
                        subprocess.CompletedProcess(cmd, 0, stdout="", stderr=""))
    tf.Docker("norte").publicar("t/x", "m", via="a")
    assert "-u" not in chamadas[0] and "mosquitto-a" in chamadas[0] and "g2-tools-norte" in chamadas[0]
