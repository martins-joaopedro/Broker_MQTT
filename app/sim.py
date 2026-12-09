#!/usr/bin/env python3
"""sim.py - simuladores de teste do SmartCity-FogNet. Escolha o papel com ROLE:

  sensor  : dispara um evento aleatório a cada INTERVAL s (QoS 0 normal; QoS 1 + reenvio até o ACK para alertas)
  atuador : sessão persistente, espera comandos, executa, confirma em .../state
  grupo   : consome entrega/# (sessão persistente + dedup); em WARNING/CRITICAL manda comando ao atuador
            e reenvia até a confirmação (o padrão "G7 reenvia")
  painel  : web (porta 8080): feed ao vivo, contadores, cenários e botões de falha (via Docker)
"""
import collections
import http.client
import http.server
import json
import os
import queue
import random
import socket
import threading
import time

import paho.mqtt.client as mqtt

E = os.environ.get
ROLE = E("ROLE", "sensor")
HOST = E("MQTT_HOST", "mqtt-norte")
ZONE = E("ZONE_ID", "zona-norte-jf")
ZONA = E("ZONA", "norte")                    # só para achar os containers do Docker
NAME = E("NAME", f"{ROLE}-01")
ACT = E("ACTUATOR_ID", "act-sirene-01")
INTERVAL = float(E("INTERVAL", 2))
RESEND = float(E("RESEND", 6))
PW, PC = int(E("P_WARN", 22)), int(E("P_CRIT", 8))   # % de WARNING e de CRITICAL


def agora():
    return int(time.time() * 1000)


def log(*a):
    print(time.strftime("%H:%M:%S"), f"[{ROLE}]", *a, flush=True)


def cliente(cid, persistente, on_connect, on_message, on_disconnect=None):
    c = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2, client_id=cid,
                    clean_session=not persistente, protocol=mqtt.MQTTv311)
    c.on_connect, c.on_message = on_connect, on_message
    if on_disconnect:
        c.on_disconnect = on_disconnect
    c.reconnect_delay_set(1, 10)
    c.connect_async(HOST, int(E("MQTT_PORT", 1883)), keepalive=10)
    c.loop_start()
    return c


def json_ou_none(b):
    try:
        return json.loads(b)
    except ValueError:
        return None


# ------------------------------------------------------------------ eventos
METRICAS = {  # metric_type: (unidade, min, max)
    "river_level_cm": ("cm", 80, 450), "rain_mm_h": ("mm/h", 0, 120),
    "temperature_c": ("C", 15, 42), "air_pm25": ("ug/m3", 5, 180)}
LIMITES = {"river_level_cm": (300, 400), "rain_mm_h": (50, 90),
           "temperature_c": (32, 38), "air_pm25": (60, 120)}   # (warning, critical)


def novo_evento(sensor_id, status=None):
    m = random.choice(list(METRICAS))
    unit, lo, hi = METRICAS[m]
    warn, crit = LIMITES[m]
    status = status or random.choices(["NORMAL", "WARNING", "CRITICAL_ALERT"], [100 - PW - PC, PW, PC])[0]
    faixa = {"NORMAL": (lo, warn), "WARNING": (warn, crit), "CRITICAL_ALERT": (crit, hi)}[status]
    return {"event_id": f"evt-{agora()}-{random.randint(1000, 9999)}", "sensor_id": sensor_id,
            "zone_id": ZONE, "metric_type": m, "value": round(random.uniform(*faixa), 1),
            "unit": unit, "timestamp": agora(), "status": status}


def destino(e):
    """(tópico, QoS): rotina em QoS 0; WARNING e crítico em QoS 1 (precisam de ACK)."""
    if e["status"] == "CRITICAL_ALERT":
        return f"city/{e['zone_id']}/alerts/critical", 1
    return f"city/{e['zone_id']}/telemetry/{e['metric_type']}", 0 if e["status"] == "NORMAL" else 1


# ------------------------------------------------------------------- sensor
def sensor():
    pend, trava, ligado = {}, threading.Lock(), threading.Event()   # outbox: event_id -> (tópico, corpo, quando)

    def on_connect(c, u, f, rc, p):
        ligado.set()
        c.subscribe(f"ack/{ZONE}/{NAME}", 1)
        log("conectado ao broker; esperando ACKs em", f"ack/{ZONE}/{NAME}")

    def on_message(c, u, m):
        a = json_ou_none(m.payload) or {}
        with trava:
            era_nosso = pend.pop(a.get("event_id"), None)
        if era_nosso:
            log(f"ACK {a.get('status')} {a.get('event_id')}")

    c = cliente(NAME, False, on_connect, on_message, lambda *a: ligado.clear())
    while True:
        e = novo_evento(NAME)
        t, q = destino(e)
        corpo = json.dumps(e)
        if q:
            with trava:
                pend[e["event_id"]] = (t, corpo, time.time())
        if ligado.is_set():
            c.publish(t, corpo, qos=q)
        log(f"ENVIOU [{e['status']}] {e['metric_type']}={e['value']} qos{q} {e['event_id']}"
            + ("" if ligado.is_set() else "  (sem conexão: fica no outbox)"))
        if ligado.is_set():                       # reenvia o que ficou sem ACK
            with trava:
                velhos = [(i, v) for i, v in pend.items() if time.time() - v[2] > RESEND]
                for i, v in velhos:
                    pend[i] = (v[0], v[1], time.time())
            for i, v in velhos:
                c.publish(v[0], v[1], qos=1)
                log("REENVIOU (sem ACK)", i)
        time.sleep(INTERVAL)


# ------------------------------------------------------------------ atuador
def atuador():
    feitos = {}   # command_id -> payload do estado (para responder duplicados)
    topico = f"city/{ZONE}/actuators/{ACT}"

    def on_connect(c, u, f, rc, p):
        c.subscribe(topico, 1)
        log(f"{ACT} conectado (sessão anterior: {f.session_present}); esperando em {topico}")

    def on_message(c, u, m):
        cmd = json_ou_none(m.payload)
        if not isinstance(cmd, dict) or not cmd.get("command_id"):
            log("comando inválido ignorado:", m.payload[:80])
            return
        cid = cmd["command_id"]
        if cid in feitos:
            c.publish(topico + "/state", feitos[cid], qos=1)
            log("comando DUPLICADO; reenviei o estado", cid)
            return
        vencido = agora() > cmd.get("issued_at", agora()) + cmd.get("ttl_ms", 30000)
        estado = "EXPIRED" if vencido else "EXECUTED"
        if vencido:
            log(f"COMANDO VENCIDO, descartado {cid}")
        else:
            log(f"*** {ACT} ACIONADO: {cmd.get('action')} (motivo: {cmd.get('reason_status')} {cmd.get('reason_event_id')})")
        feitos[cid] = json.dumps({"command_id": cid, "actuator_id": ACT, "state": estado, "timestamp": agora()})
        c.publish(topico + "/state", feitos[cid], qos=1)

    cliente(ACT, True, on_connect, on_message)
    threading.Event().wait()


# -------------------------------------------------------------------- grupo
def grupo():
    vistos, cmds, trava = collections.OrderedDict(), {}, threading.Lock()
    gatilho = set(E("TRIGGER_STATUSES", "WARNING,CRITICAL_ALERT").split(","))
    ligado = threading.Event()

    def on_connect(c, u, f, rc, p):
        ligado.set()
        c.subscribe([("entrega/#", 1), ("city/+/actuators/+/state", 1)])
        log(f"{NAME} conectado (sessão anterior: {f.session_present}); assinando entrega/# e .../state")

    def comandar(c, e):
        cid = f"cmd-{agora()}-{random.randint(1000, 9999)}"
        t = f"city/{e['zone_id']}/actuators/{ACT}"
        corpo = json.dumps({"command_id": cid, "actuator_id": ACT, "action": "ACTIVATE_SIREN",
                            "reason_event_id": e["event_id"], "reason_status": e["status"],
                            "issued_at": agora(), "ttl_ms": int(E("CMD_TTL_MS", 30000))})
        with trava:
            cmds[cid] = [t, corpo, time.time(), 1]
        c.publish(t, corpo, qos=1)
        log(f"COMANDO enviado ao atuador {cid} (por {e['status']} {e['event_id']})")

    def on_message(c, u, m):
        p = json_ou_none(m.payload)
        if not isinstance(p, dict):
            return
        if m.topic.endswith("/state"):
            with trava:
                esperado = cmds.pop(p.get("command_id"), None)
            if esperado:
                log(f"CONFIRMAÇÃO do atuador: {p.get('state')} {p.get('command_id')}")
            return
        if p.get("event_id") in vistos:
            log("duplicado ignorado", p.get("event_id"))
            return
        vistos[p["event_id"]] = 1
        while len(vistos) > 5000:
            vistos.popitem(last=False)
        log(f"RECEBEU [{p.get('status')}] {p.get('metric_type')}={p.get('value')} {p.get('event_id')}")
        if p.get("status") in gatilho:
            comandar(c, p)

    c = cliente(NAME, True, on_connect, on_message, lambda *a: ligado.clear())

    def reenviar():   # sem confirmação do atuador: reenvia até 5 vezes
        while True:
            time.sleep(2)
            if not ligado.is_set():
                continue
            with trava:
                vencidos = [(i, v) for i, v in cmds.items() if time.time() - v[2] > RESEND]
                for i, v in vencidos:
                    v[2], v[3] = time.time(), v[3] + 1
                    if v[3] > 5:
                        cmds.pop(i)
                        log("SEM CONFIRMAÇÃO após 5 tentativas", i)
                    else:
                        c.publish(v[0], v[1], qos=1)
                        log(f"REENVIOU comando {i} (tentativa {v[3]})")

    threading.Thread(target=reenviar, daemon=True).start()
    threading.Event().wait()


# ------------------------------------------------------------------- painel
FEED, ASSIN, TRAVA_P = collections.deque(maxlen=400), [], threading.Lock()
CONTAINERS = [f"broker-ativo-{ZONA}", f"broker-passivo-{ZONA}", f"load-balancer-mqtt-{ZONA}", f"g2-{ZONA}"]
PAINEL = {}


def classificar(t):
    if t.startswith("entrega/"):
        return "entrega"
    if t.startswith("ack/"):
        return "ack"
    if t.startswith("dlq/"):
        return "dlq"
    if "/actuators/" in t:
        return "estado" if t.endswith("/state") else "comando"
    return "entrada"


def painel_on_message(c, u, m):
    corpo = json_ou_none(m.payload)
    item = {"t": agora(), "kind": classificar(m.topic), "topic": m.topic,
            "p": corpo if corpo is not None else m.payload[:200].decode("utf-8", "replace")}
    with TRAVA_P:
        FEED.append(item)
        for q in ASSIN:
            q.put(item)


def pub(t, obj, q=1):
    PAINEL["c"].publish(t, json.dumps(obj), qos=q)


def cenario(nome):
    sid = "sensor-manual"
    if nome in ("normal", "warning", "critical"):
        e = novo_evento(sid, {"normal": "NORMAL", "warning": "WARNING", "critical": "CRITICAL_ALERT"}[nome])
        t, q = destino(e)
        pub(t, e, q)
    elif nome == "duplicado":   # reenvia o mesmo evento 3 s depois (já entregue): espera-se ACK DUPLICATE
        e = novo_evento(sid, "WARNING")
        t, q = destino(e)
        pub(t, e, q)
        threading.Timer(3, pub, (t, e, q)).start()
    elif nome == "invalido":    # falta quase tudo: espera-se ACK REJECTED + DLQ
        pub(f"city/{ZONE}/telemetry/x", {"event_id": f"evt-bad-{agora()}", "sensor_id": sid})
    elif nome == "banana":      # fora do ACL: o broker descarta em silêncio
        pub("banana", {"x": 1})
        pub(f"city/{ZONE}/sensors/banana", {"x": 1})
        painel_on_message(None, None, type("M", (), {"topic": "nota/acl", "payload": json.dumps(
            {"nota": "publicado em banana e em city/.../sensors/banana: nada deve aparecer; veja 'docker logs "
                     f"broker-ativo-{ZONA} | grep -i denied'"}).encode()}))


def docker(metodo, caminho):
    class U(http.client.HTTPConnection):
        def connect(self):
            self.sock = socket.socket(socket.AF_UNIX)
            self.sock.connect("/var/run/docker.sock")
    c = U("localhost", timeout=20)
    c.request(metodo, caminho)
    r = c.getresponse()
    return r.status, r.read()


def estado_containers():
    saida = {}
    for n in CONTAINERS:
        try:
            s, b = docker("GET", f"/containers/{n}/json")
            st = json.loads(b)["State"] if s == 200 else {}
            saida[n] = (st.get("Health") or {}).get("Status") or st.get("Status", "?")
        except OSError:
            saida[n] = "sem-docker"
    return saida


class H(http.server.BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def resp(self, corpo, tipo="application/json", code=200):
        b = corpo if isinstance(corpo, bytes) else (corpo if isinstance(corpo, str) else json.dumps(corpo)).encode()
        self.send_response(code)
        self.send_header("Content-Type", tipo + "; charset=utf-8")
        self.send_header("Content-Length", str(len(b)))
        self.end_headers()
        self.wfile.write(b)

    def do_GET(self):
        if self.path == "/":
            self.resp(PAGINA, "text/html")
        elif self.path == "/api/status":
            self.resp({"zone": ZONE, "containers": estado_containers()})
        elif self.path == "/events":
            q = queue.Queue()
            with TRAVA_P:
                backlog = list(FEED)
                ASSIN.append(q)
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.end_headers()
            try:
                for i in backlog:
                    self.wfile.write(f"data: {json.dumps(i)}\n\n".encode())
                while True:
                    try:
                        self.wfile.write(f"data: {json.dumps(q.get(timeout=15))}\n\n".encode())
                    except queue.Empty:
                        self.wfile.write(b": ping\n\n")
                    self.wfile.flush()
            except OSError:
                pass
            finally:
                with TRAVA_P:
                    ASSIN.remove(q)
        else:
            self.resp({"erro": "nao_encontrado"}, code=404)

    def do_POST(self):
        d = json_ou_none(self.rfile.read(int(self.headers.get("Content-Length", 0))) or b"{}") or {}
        if self.path == "/api/cenario":
            cenario(d.get("nome", ""))
            self.resp({"ok": True})
        elif self.path == "/api/docker" and d.get("container") in CONTAINERS:
            acao = {"parar": "stop?t=5", "subir": "start", "reiniciar": "restart?t=5"}.get(d.get("acao"))
            s, _ = docker("POST", f"/containers/{d['container']}/{acao}") if acao else (400, b"")
            self.resp({"ok": s < 300, "http": s})
        else:
            self.resp({"erro": "pedido_invalido"}, code=400)


def painel():
    def on_connect(c, u, f, rc, p):
        c.subscribe([("city/+/telemetry/#", 1), ("city/+/alerts/critical", 1), ("entrega/#", 1),
                     ("ack/#", 1), ("dlq/#", 1), ("city/+/actuators/#", 1)])
        log("painel conectado e assinando os tópicos liberados no ACL")

    PAINEL["c"] = cliente("painel-" + ZONA, False, on_connect, painel_on_message)
    srv = http.server.ThreadingHTTPServer(("0.0.0.0", 8080), H)
    srv.daemon_threads = True
    log("painel em http://localhost:8080")
    srv.serve_forever()


PAGINA = """<!doctype html><html lang="pt-BR"><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>FogNet: painel de testes</title>
<style>
:root{--bg:#f4f5f2;--fg:#1d2420;--card:#fff;--bd:#d5d9d2;--mut:#69726b;--ok:#1b7a3e;--warn:#a96a00;--bad:#c42b2b;--in:#1f5fbf;--act:#7a3fb0;--sel:#fff3c4}
@media(prefers-color-scheme:dark){:root{--bg:#121714;--fg:#e4e9e5;--card:#1b221e;--bd:#33403a;--mut:#93a097;--ok:#4cc27a;--warn:#e0a53a;--bad:#f06a6a;--in:#6ea4f5;--act:#b98ae6;--sel:#3d3410}}
*{box-sizing:border-box}body{margin:0;padding:16px;background:var(--bg);color:var(--fg);font:14px/1.45 system-ui,sans-serif}
h1{font-size:18px;margin:0 0 2px}h2{font-size:13px;margin:0 0 8px;font-weight:600}p.s{margin:0 0 10px;color:var(--mut)}
section{background:var(--card);border:1px solid var(--bd);border-radius:6px;padding:12px;margin-bottom:12px}
.row{display:flex;flex-wrap:wrap;gap:8px}.comp{border:1px solid var(--bd);border-radius:6px;padding:8px 10px;min-width:210px}
.comp b{display:block;font-weight:600}.dot{display:inline-block;width:9px;height:9px;border-radius:50%;margin-right:6px;background:var(--mut)}
.healthy .dot,.running .dot{background:var(--ok)}.exited .dot,.unhealthy .dot{background:var(--bad)}.starting .dot{background:var(--warn)}
button{font:inherit;color:var(--fg);background:var(--card);border:1px solid var(--bd);border-radius:5px;padding:5px 10px;cursor:pointer}
button:hover{border-color:var(--fg)}button:focus-visible{outline:2px solid var(--in);outline-offset:1px}
.comp button{padding:2px 7px;margin:6px 4px 0 0;font-size:12px}
.n{min-width:96px}.n span{display:block;font-size:22px;font-weight:600;font-variant-numeric:tabular-nums}.n small{color:var(--mut)}
.tw{overflow:auto;max-height:34vh}table{border-collapse:collapse;width:100%}th{text-align:left;font-weight:600;color:var(--mut);padding:2px 10px 4px 0;white-space:nowrap}
td{padding:3px 10px 3px 0;border-top:1px solid var(--bd);white-space:nowrap;font-variant-numeric:tabular-nums}
tr[data-ev]{cursor:pointer}td.ok{color:var(--ok)}td.bad{color:var(--bad);font-weight:600}td.wait,td.na,td.id{color:var(--mut)}
.cols{display:grid;grid-template-columns:repeat(auto-fit,minmax(250px,1fr));gap:12px;margin-bottom:12px}
.col{background:var(--card);border:1px solid var(--bd);border-radius:6px;display:flex;flex-direction:column;max-height:46vh}
.col h2{margin:0;padding:10px 12px;border-bottom:3px solid var(--c)}.col .l{overflow:auto;padding:8px;display:flex;flex-direction:column;gap:6px}
.card{border:1px solid var(--bd);border-left:4px solid var(--c);border-radius:4px;padding:5px 8px;cursor:pointer;font-size:13px}
.card .h{display:flex;justify-content:space-between;gap:8px;font-weight:600}.card .t{color:var(--mut);font-weight:400}
.card small{display:block;color:var(--mut);word-break:break-all}
.CRITICAL_ALERT,.REJECTED,.EXPIRED{color:var(--bad)!important;font-weight:600}.WARNING{color:var(--warn)!important;font-weight:600}.EXECUTED,.DELIVERED{color:var(--ok)!important}
.sel{background:var(--sel)!important;outline:2px solid var(--warn)}
</style>
<h1>Painel de testes do G2</h1><p class="s" id="zona">conectando...</p>
<section><h2>Componentes da região (parar e subir para simular falhas)</h2><div class="row" id="comps"></div></section>
<section><h2>Disparar cenários</h2><div class="row">
<button data-c="normal">Evento NORMAL</button><button data-c="warning">Evento WARNING</button><button data-c="critical">Evento CRITICAL</button>
<button data-c="duplicado">Mesmo evento duas vezes</button><button data-c="invalido">Payload inválido</button><button data-c="banana">Tópico fora do ACL</button>
<button id="limpar">Limpar telas</button></div><p class="s" id="aviso" style="margin:8px 0 0"></p></section>
<section><h2>Rastro de cada evento: do sensor até o atuador (clique numa linha ou caixa para seguir o mesmo evento nas colunas)</h2>
<div class="tw"><table><thead><tr><th>Hora</th><th>Status</th><th>Medida</th><th>Evento</th><th>Sensor enviou</th><th>G2 entregou</th><th>ACK ao sensor</th><th>Grupo comandou</th><th>Atuador respondeu</th></tr></thead><tbody id="trb"></tbody></table></div>
<p class="s" style="margin:8px 0 0">O painel só enxerga o atuador quando ele responde em .../state. "não chegou" (mais de 10 s) mostra em qual etapa o evento parou.</p></section>
<div class="cols">
<div class="col" style="--c:var(--in)"><h2>Sensores</h2><div class="l" id="c-sensor"></div></div>
<div class="col" style="--c:var(--ok)"><h2>G2 (broker): entrega, ACK, DLQ</h2><div class="l" id="c-g2"></div></div>
<div class="col" style="--c:var(--warn)"><h2>Grupos (G7 simulado): comandos</h2><div class="l" id="c-grupo"></div></div>
<div class="col" style="--c:var(--act)"><h2>Atuadores: respostas</h2><div class="l" id="c-atuador"></div></div></div>
<section><h2>Contadores desde que a página abriu</h2><div class="row" id="cnt"></div></section>
<script>
const NOMES=[["entrada","Sensor enviou"],["entrega","G2 entregou"],["ack","ACKs"],["dup","Duplicados"],["rej","Rejeitados"],["dlq","DLQ"],["cmd","Comandos"],["exec","Atuador respondeu"]];
const cnt={},T={},C={},COLS={entrada:"c-sensor",entrega:"c-g2",ack:"c-g2",dlq:"c-g2",comando:"c-grupo",estado:"c-atuador"};let ORD=[],sel=null;
document.getElementById("cnt").innerHTML=NOMES.map(([k,n])=>`<div class="n"><span id="n-${k}">0</span><small>${n}</small></div>`).join("");
const bump=k=>{cnt[k]=(cnt[k]||0)+1;document.getElementById("n-"+k).textContent=cnt[k]};
const mark=()=>document.querySelectorAll("[data-ev]").forEach(e=>e.classList.toggle("sel",e.dataset.ev===sel));
function rastro(i){const p=i.p,k=i.kind;let ev;
 if(k==="comando"){ev=p.reason_event_id;C[p.command_id]=ev}else if(k==="estado")ev=C[p.command_id];else ev=p.event_id;
 if(!ev)return null;
 let t=T[ev];if(!t){t=T[ev]={t0:i.t,st:p.status||p.reason_status||"?",m:"",s:{}};ORD.unshift(ev);if(ORD.length>40)delete T[ORD.pop()]}
 const s=t.s;
 if(k==="entrada"){t.st=p.status;t.m=p.metric_type+" = "+p.value;if(!s.sensor){t.t0=i.t;s.sensor={t:i.t}}}
 else if(k==="entrega"){if(!t.m){t.st=p.status;t.m=p.metric_type+" = "+p.value}s.entrega={t:i.t}}
 else if(k==="ack")s.ack={t:i.t,l:p.status};else if(k==="comando")s.cmd={t:i.t};else if(k==="estado")s.exec={t:i.t,l:p.state};
 return ev}
function cell(t,k,need){const s=t.s[k];if(s)return["ok","✓ "+(s.l?s.l+" ":"")+"+"+(s.t-t.t0)+" ms"];
 if(!need)return["na","n/a"];return Date.now()-t.t0>10000?["bad","não chegou"]:["wait","aguardando"]}
function renderTr(){const b=document.getElementById("trb");b.textContent="";
 ORD.forEach(ev=>{const t=T[ev],need=t.st!=="NORMAL",tr=document.createElement("tr");tr.dataset.ev=ev;
  [["",new Date(t.t0).toLocaleTimeString()],[t.st,t.st],["",t.m],["id",ev.slice(-10)],cell(t,"sensor",true),cell(t,"entrega",true),cell(t,"ack",need),cell(t,"cmd",need),cell(t,"exec",need)]
  .forEach(([c,x])=>{const td=document.createElement("td");td.className=c;td.textContent=x;tr.appendChild(td)});b.appendChild(tr)});mark()}
function add(i){const p=i.p,k=i.kind;
 if(p&&p.nota){document.getElementById("aviso").textContent=p.nota;return}
 if(!p||typeof p!=="object"||!COLS[k])return;
 if(k==="entrada"||k==="entrega"||k==="dlq")bump(k);if(k==="comando")bump("cmd");
 if(k==="ack"){bump("ack");if(p.status==="DUPLICATE")bump("dup");if(p.status==="REJECTED")bump("rej")}
 if(k==="estado"&&p.state==="EXECUTED")bump("exec");
 const ev=rastro(i),st=p.status||p.state||"",u=p.unit||"";
 const R={entrada:[p.sensor_id,p.metric_type+" = "+p.value+" "+u,i.topic],entrega:["G2 entregou",p.metric_type+" = "+p.value+" "+u,i.topic],
  ack:["G2 respondeu ACK",p.event_id+(p.reason?" ("+p.reason+")":""),i.topic],dlq:["G2 enviou à DLQ",p.motivo+": "+p.detalhe,i.topic],
  comando:["Grupo comandou",p.action+" para "+p.actuator_id,"motivo: "+p.reason_status+" "+p.reason_event_id],
  estado:[p.actuator_id,"recebeu o comando e respondeu",p.command_id]}[k];
 const d=document.createElement("div");d.className="card";if(ev)d.dataset.ev=ev;
 const h=document.createElement("div");h.className="h";const a=document.createElement("span");a.textContent=R[0];
 const b=document.createElement("span");b.className="t "+st;b.textContent=(st?st+" ":"")+new Date(i.t).toLocaleTimeString();h.append(a,b);
 const l1=document.createElement("div");l1.textContent=R[1];const l2=document.createElement("small");l2.textContent=R[2];
 d.append(h,l1,l2);const col=document.getElementById(COLS[k]);col.prepend(d);while(col.children.length>60)col.lastChild.remove();renderTr()}
document.addEventListener("click",e=>{const x=e.target.closest("[data-ev]");sel=x&&x.dataset.ev!==sel?x.dataset.ev:null;mark()});
document.getElementById("limpar").onclick=()=>{Object.values(COLS).concat("trb").forEach(id=>document.getElementById(id).textContent="");
 for(const k in T)delete T[k];ORD=[];NOMES.forEach(([k])=>{cnt[k]=0;document.getElementById("n-"+k).textContent=0});document.getElementById("aviso").textContent=""};
document.querySelectorAll("[data-c]").forEach(b=>b.onclick=()=>fetch("/api/cenario",{method:"POST",body:JSON.stringify({nome:b.dataset.c})}));
const es=new EventSource("/events");es.onmessage=e=>add(JSON.parse(e.data));setInterval(renderTr,2000);
async function status(){try{const r=await(await fetch("/api/status")).json();document.getElementById("zona").textContent="Região: "+r.zone;
 document.getElementById("comps").innerHTML=Object.entries(r.containers).map(([n,s])=>`<div class="comp ${s}"><b><span class="dot"></span>${n}</b>${s}<br>`+
  ["parar","subir","reiniciar"].map(a=>`<button data-n="${n}" data-a="${a}">${a}</button>`).join("")+`</div>`).join("");
 document.querySelectorAll("[data-n]").forEach(b=>b.onclick=()=>fetch("/api/docker",{method:"POST",body:JSON.stringify({container:b.dataset.n,acao:b.dataset.a})}).then(status))}catch(e){}}
status();setInterval(status,3000);
</script></html>"""


if __name__ == "__main__":
    {"sensor": sensor, "atuador": atuador, "grupo": grupo, "painel": painel}[ROLE]()