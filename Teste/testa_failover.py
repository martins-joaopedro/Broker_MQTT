#!/usr/bin/env python3
"""Teste de failover A/B do G2 (parte do T).

Cenário do esboço: A ativo -> docker kill em A -> produtores seguem via B -> A volta ->
pendentes encaminhados sem duplicação lógica. Mais o caso "A e B caem".

Pré-requisito (na pasta grupo-2/):
    docker compose -f compose.g2.yml --profile test up -d --build
Uso:
    python testa_failover.py                  # zona sul (variável ZONA ou .env)
    TESTE_BRIDGE=1 python testa_failover.py   # inclui o teste da bridge B->A (depende do trabalho do I)

Sai com código 1 se algum passo falhar. Ele DERRUBA e religa brokers: só rode em ambiente de teste.
A lógica é separada do Docker (classe Docker abaixo), então é testada em test_failover_logica.py.
"""
import csv
import io
import json
import os
import subprocess
import sys
import time
import uuid


# ---------------------------------------------------------------- relatório
class Relatorio:
    def __init__(self, imprimir=True):
        self.itens = []
        self.imprimir = imprimir

    def _add(self, tipo, msg):
        self.itens.append((tipo, msg))
        if self.imprimir:
            print(f"[{tipo}] {msg}", flush=True)

    def passou(self, msg):
        self._add("PASSOU", msg)

    def falhou(self, msg):
        self._add("FALHOU", msg)

    def info(self, msg):
        self._add("INFO", msg)

    def pulou(self, msg):
        self._add("PULOU", msg)

    def secao(self, titulo):
        if self.imprimir:
            print(f"\n== {titulo} ==", flush=True)

    def conta(self, tipo):
        return sum(1 for t, _ in self.itens if t == tipo)

    @property
    def ok(self):
        return self.conta("FALHOU") == 0


# ---------------------------------------------------------------- cenário (independe do Docker)
def esperar(amb, condicao, limite, passo=1.0):
    """Repete condicao() até dar verdadeiro ou estourar 'limite' segundos (relógio do ambiente)."""
    t0 = amb.agora()
    while amb.agora() - t0 <= limite:
        if condicao():
            return True
        amb.dormir(passo)
    return False


def publicar_com_retry(amb, topico, payload, limite):
    """Tenta publicar pelo proxy até conseguir. Devolve o tempo gasto, ou None se estourou."""
    t0 = amb.agora()
    while amb.agora() - t0 <= limite:
        if amb.publicar(topico, payload, via="proxy", timeout=4):
            return amb.agora() - t0
        amb.dormir(1)
    return None


def msg(n=None):
    return json.dumps({"event_id": f"f-{uuid.uuid4().hex[:8]}" if n is None else f"f-{n}"})


def executar(amb, rto_max=25, bridge=False, topico="city/zona-teste-jf/telemetry/failover",
             espera_ponte=15, n_ponte=5, relatorio=None):
    r = relatorio or Relatorio()
    try:
        # ---- 0. ponto de partida
        r.secao("0. Ponto de partida")
        faltando = [c for c in ("a", "b", "proxy") if not amb.saudavel(c)]
        if faltando:
            r.falhou(f"contêineres não saudáveis: {faltando} (suba o compose antes)")
            return r
        r.passou("A, B e proxy saudáveis")

        s = amb.stats()
        if not (s.get("a", {}).get("status") == "UP" and s.get("b", {}).get("status") == "UP"):
            r.falhou(f"o proxy não vê A e B como UP: {s}")
            return r
        principal = "a" if s["a"].get("bck") == "0" else "b"
        reserva = "b" if principal == "a" else "a"
        r.passou(f"proxy enxerga os dois brokers UP (principal={principal.upper()}, reserva={reserva.upper()})")

        # ---- 1. operação normal
        r.secao("1. Operação normal: o tráfego vai para o principal")
        antes = amb.stats()[principal]["stot"]
        if amb.publicar(topico, msg(), via="proxy", timeout=5):
            depois = amb.stats()[principal]["stot"]
            if depois > antes:
                r.passou(f"publicação passou pelo proxy e foi para {principal.upper()}")
            else:
                r.falhou(f"publicou, mas o tráfego não foi contabilizado em {principal.upper()}")
        else:
            r.falhou("não consegui publicar pelo proxy em operação normal")

        # ---- 2. failover (docker kill no principal)
        r.secao(f"2. Failover: derrubar {principal.upper()} (docker kill)")
        amb.sem_restart(principal)  # senão o Docker religa o broker em segundos e não há failover a observar
        reserva_antes = amb.stats()[reserva]["stot"]
        amb.matar(principal)
        rto = publicar_com_retry(amb, topico, msg(), rto_max)
        if rto is None:
            r.falhou(f"produtores não voltaram a publicar em {rto_max}s")
        else:
            r.passou(f"produtores voltaram a publicar via {reserva.upper()} em {rto:.1f}s (RTO)")
            if amb.stats()[reserva]["stot"] > reserva_antes:
                r.passou(f"o proxy contabilizou o novo tráfego em {reserva.upper()}")
            else:
                r.falhou(f"publicou, mas o tráfego não aparece em {reserva.upper()}")

        enviado = msg()
        if amb.ida_e_volta(topico, enviado, via="proxy"):
            r.passou(f"fim a fim via {reserva.upper()}: publicação chegou a um assinante")
        else:
            r.falhou(f"fim a fim via {reserva.upper()}: a mensagem não chegou ao assinante")

        # ---- 3. o principal volta (observação do failback)
        r.secao(f"3. {principal.upper()} volta")
        amb.iniciar(principal)
        if amb.esperar_saudavel(principal, 60):
            r.passou(f"{principal.upper()} voltou saudável")
        else:
            r.falhou(f"{principal.upper()} não voltou saudável em 60s")
        if esperar(amb, lambda: amb.stats().get(principal, {}).get("status") == "UP", 30):
            antes_p, antes_r = amb.stats()[principal]["stot"], amb.stats()[reserva]["stot"]
            amb.publicar(topico, msg(), via="proxy", timeout=5)
            s2 = amb.stats()
            destino = principal if s2[principal]["stot"] > antes_p else (reserva if s2[reserva]["stot"] > antes_r else "?")
            if destino == principal:
                r.info(f"FAILBACK AUTOMÁTICO: conexões novas voltaram para {principal.upper()} "
                       "(o esboço recomenda manter B ativo: ver 'troca de papéis' no runbook)")
            else:
                r.info(f"sem failback: conexões novas continuam em {destino.upper()}")
        else:
            r.falhou(f"o proxy não marcou {principal.upper()} como UP em 30s")

        # ---- 4. bridge B -> A (store-and-forward)
        r.secao("4. Bridge: pendentes encaminhados quando o principal volta")
        if not bridge:
            r.pulou("TESTE_BRIDGE=0 (a bridge A<->B é do I; ligue com TESTE_BRIDGE=1 quando existir)")
        else:
            cid = f"tester-bridge-{uuid.uuid4().hex[:6]}"
            amb.escutar(topico, alvo=principal, janela=1, cid=cid)   # cria a sessão persistente no principal
            amb.parar(principal)                                     # parada graciosa: a sessão é gravada em disco
            ids = [f"p-{uuid.uuid4().hex[:6]}-{i}" for i in range(n_ponte)]
            ok_pub = True
            for i in ids:
                ok_pub &= publicar_com_retry(amb, topico, json.dumps({"event_id": i}), rto_max) is not None
            if not ok_pub:
                r.falhou("não consegui publicar as mensagens pendentes com o principal parado")
            amb.iniciar(principal)
            amb.esperar_saudavel(principal, 60)
            amb.dormir(espera_ponte)                                 # tempo para a bridge reconectar e encaminhar
            recebidas = amb.escutar(topico, alvo=principal, janela=8, cid=cid)
            vistos = [json.loads(x)["event_id"] for x in recebidas if x.strip().startswith("{")]
            esperados = set(ids)
            chegaram = esperados & set(vistos)
            duplicadas = len(vistos) - len(set(vistos))
            if chegaram == esperados and duplicadas == 0:
                r.passou(f"as {len(ids)} mensagens pendentes chegaram ao principal, sem duplicação")
            else:
                r.falhou(f"pendentes: chegaram {len(chegaram)}/{len(ids)}, duplicadas={duplicadas}")

        # ---- 5. A e B caem
        r.secao("5. A e B caem: só o outbox do produtor retém mensagens")
        for b in ("a", "b"):
            amb.sem_restart(b)
            amb.matar(b)
        amb.dormir(8)  # tempo para o proxy marcar os dois como DOWN
        if amb.publicar(topico, msg(), via="proxy", timeout=4):
            r.falhou("a publicação deu certo sem nenhum broker no ar (há buffer escondido?)")
        else:
            r.passou("sem broker, a publicação falha de imediato: só o outbox durável do produtor retém")
        for b in ("a", "b"):
            amb.iniciar(b)
        for b in ("a", "b"):
            amb.esperar_saudavel(b, 60)
        rto2 = publicar_com_retry(amb, topico, msg(), rto_max + 20)
        if rto2 is None:
            r.falhou("o sistema não voltou a aceitar publicações depois de religar A e B")
        else:
            r.passou(f"sistema voltou a aceitar publicações {rto2:.1f}s depois de religar A e B")
    finally:
        amb.restaurar()
    return r


# ---------------------------------------------------------------- ambiente real (Docker)
def ler_env(caminho=".env"):
    valores = {}
    if os.path.exists(caminho):
        with open(caminho, encoding="utf-8") as f:
            for linha in f:
                linha = linha.strip()
                if linha and not linha.startswith("#") and "=" in linha:
                    k, _, v = linha.partition("=")
                    valores[k.strip()] = v.strip()
    valores.update({k: v for k, v in os.environ.items() if k in valores or k in (
        "ZONA", "RTO_MAX", "TESTE_BRIDGE", "BRIDGE_TOPIC", "TEST_USER", "TEST_PASSWORD")})
    return valores


def parse_stats_csv(texto):
    """CSV do painel do HAProxy ('/stats;csv'): primeira linha '# pxname,svname,...'. Mapeia pelo NOME das colunas."""
    linhas = [l for l in texto.strip().splitlines() if l.strip()]
    if not linhas:
        return {}
    cabecalho = linhas[0].lstrip("# ").split(",")
    saida = {}
    for registro in csv.reader(io.StringIO("\n".join(linhas[1:]))):
        dado = dict(zip(cabecalho, registro))
        if dado.get("pxname") == "mqtt_g2" and dado.get("svname") in ("a", "b"):
            saida[dado["svname"]] = {
                "status": dado.get("status", ""),
                "bck": dado.get("bck", ""),
                "scur": int(dado.get("scur") or 0),
                "stot": int(dado.get("stot") or 0),
            }
    return saida


class Docker:
    HOSTS = {"proxy": "mqtt-g2", "a": "mosquitto-a", "b": "mosquitto-b"}

    def __init__(self, zona="sul", usuario="", senha=""):
        self.zona = zona
        self.usuario, self.senha = usuario, senha
        self.nomes = {"a": f"mosquitto-a-{zona}", "b": f"mosquitto-b-{zona}",
                      "proxy": f"mqtt-g2-{zona}", "tools": f"g2-tools-{zona}"}

    def sh(self, *args, timeout=60):
        return subprocess.run(["docker", *args], capture_output=True, text=True, timeout=timeout)

    def agora(self):
        return time.monotonic()

    def dormir(self, s):
        time.sleep(s)

    def saudavel(self, c):
        r = self.sh("inspect", "-f", "{{.State.Health.Status}}", self.nomes[c])
        return r.returncode == 0 and r.stdout.strip() == "healthy"

    def esperar_saudavel(self, c, limite):
        return esperar(self, lambda: self.saudavel(c), limite)

    def stats(self):
        r = self.sh("exec", self.nomes["proxy"], "wget", "-qO-", "http://127.0.0.1:8404/stats;csv", timeout=10)
        return parse_stats_csv(r.stdout) if r.returncode == 0 else {}

    def _auth(self):
        return ["-u", self.usuario, "-P", self.senha] if self.usuario else []

    def publicar(self, topico, payload, via="proxy", timeout=5):
        cmd = ["exec", self.nomes["tools"], "mosquitto_pub", "-h", self.HOSTS[via], "-p", "1883",
               *self._auth(), "-t", topico, "-m", payload, "-q", "1"]
        try:
            return self.sh(*cmd, timeout=timeout).returncode == 0
        except subprocess.TimeoutExpired:
            return False

    def escutar(self, topico, alvo="proxy", janela=5, cid=None):
        """Assina por 'janela' segundos e devolve as linhas recebidas (cid = sessão persistente)."""
        cmd = ["exec", self.nomes["tools"], "mosquitto_sub", "-h", self.HOSTS[alvo], "-p", "1883",
               *self._auth(), "-t", topico, "-q", "1", "-W", str(int(janela))]
        if cid:
            cmd += ["-c", "-i", cid]
        try:
            return self.sh(*cmd, timeout=janela + 15).stdout.splitlines()
        except subprocess.TimeoutExpired:
            return []

    def ida_e_volta(self, topico, payload, via="proxy"):
        cmd = ["docker", "exec", self.nomes["tools"], "mosquitto_sub", "-h", self.HOSTS[via], "-p", "1883",
               *self._auth(), "-t", topico, "-q", "1", "-C", "1", "-W", "10"]
        p = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        time.sleep(1.5)
        self.publicar(topico, payload, via=via, timeout=5)
        try:
            saida, _ = p.communicate(timeout=15)
        except subprocess.TimeoutExpired:
            p.kill()
            return False
        return payload in saida

    def matar(self, c):
        self.sh("kill", self.nomes[c])

    def parar(self, c):
        self.sh("stop", self.nomes[c], timeout=60)

    def iniciar(self, c):
        self.sh("start", self.nomes[c])

    def sem_restart(self, c):
        self.sh("update", "--restart=no", self.nomes[c])

    def restaurar(self):
        for c in ("a", "b"):
            self.sh("update", "--restart=unless-stopped", self.nomes[c])
            self.iniciar(c)
        for c in ("a", "b"):
            self.esperar_saudavel(c, 60)


def main():
    env = ler_env()
    zona = env.get("ZONA", "sul")
    amb = Docker(zona, env.get("TEST_USER", ""), env.get("TEST_PASSWORD", ""))
    print(f"Teste de failover da zona {zona} (proxy {amb.nomes['proxy']}). Isto derruba e religa A e B.", flush=True)
    r = executar(amb, rto_max=float(env.get("RTO_MAX", 25)), bridge=env.get("TESTE_BRIDGE", "0") == "1",
                 topico=env.get("BRIDGE_TOPIC", "city/zona-teste-jf/telemetry/failover"))
    print(f"\nResultado: {r.conta('PASSOU')} passaram, {r.conta('FALHOU')} falharam, "
          f"{r.conta('PULOU')} pulados.")
    print("Tudo certo." if r.ok else "Há falhas.")
    return 0 if r.ok else 1


if __name__ == "__main__":
    sys.exit(main())
