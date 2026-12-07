<<<<<<< HEAD
"""Simulador de sensores das 3 regioes (norte, sul, centro).

Cada sensor publica em smartcity/{zone_id}/{metric_type} no broker da PROPRIA regiao.
Se esse broker cair (ou parar de confirmar o PUBACK), o sensor:
  1. troca para o proximo broker da lista (failover), reenviando o mesmo event_id;
  2. guarda em buffer o que nao conseguiu enviar (store-and-forward);
  3. volta para o broker da sua regiao assim que ele responder de novo.

Uso (da sua maquina):  python simulador_sensores.py --duracao 120
Dentro do Docker:      command: python simulador_sensores.py
"""
import argparse
import json
import os
import random
import signal
import threading
=======

import json
import os
>>>>>>> teste
import time
from collections import Counter, deque

from mqtt_utils import conectar, criar_cliente

<<<<<<< HEAD
ZONE_IDS = {"norte": "zona-norte-jf", "sul": "zona-sul-jf", "centro": "zona-centro-jf"}
ZONAS = list(ZONE_IDS)
PORTAS_EXTERNAS = {"norte": 1883, "sul": 1884, "centro": 1885}

ACK_TIMEOUT = float(os.getenv("ACK_TIMEOUT", "3"))  # espera pelo PUBACK
CONNECT_TIMEOUT = float(os.getenv("CONNECT_TIMEOUT", "2.5"))  # espera pelo CONNACK
RETORNO_INTERVALO = float(os.getenv("RETORNO_INTERVALO", "8"))  # de quanto em quanto tenta voltar pra casa
BUFFER_MAX = int(os.getenv("BUFFER_MAX", "5000"))

PESOS = {"NORMAL": 80, "WARNING": 15, "CRITICAL_ALERT": 5}
FAIXAS = {"NORMAL": (60, 140), "WARNING": (150, 190), "CRITICAL_ALERT": (200, 260)}


def log(msg):
    print(f"{time.strftime('%H:%M:%S')} {msg}", flush=True)


def modo_externo():
    """EXTERNO=1/0 forca o modo; sem a variavel, fora de um container e externo."""
    valor = os.getenv("EXTERNO")
    if valor is not None:
        return valor == "1"
    return not os.path.exists("/.dockerenv")


def endereco(zona, externo):
    if externo:
        return "127.0.0.1", PORTAS_EXTERNAS[zona]
    return f"haproxy-{zona}", 1883


def brokers_para(zona_casa, externo=None):
    """Lista ordenada de brokers: o da propria zona primeiro, depois os outros."""
    if externo is None:
        externo = modo_externo()
    ordem = [zona_casa] + [z for z in ZONAS if z != zona_casa]
    return [(z, *endereco(z, externo)) for z in ordem]


class Sensor:
    def __init__(self, zona, numero, intervalo, run_id, externo=None,
                 on_gerado=None, on_ack=None, buffer_max=BUFFER_MAX):
        self.zona = zona
        self.sensor_id = f"sensor-rio-{zona}-{numero}"
        self.prefixo = f"{zona}{numero}"
        self.intervalo = intervalo
        self.run_id = run_id
        self.brokers = brokers_para(zona, externo)
        self.on_gerado = on_gerado
        self.on_ack = on_ack
        self.buffer_max = buffer_max

        self.seq = 0
        self.idx = 0  # broker preferido no momento
        self.ultimo_idx = None  # broker da ultima conexao bem sucedida
        self.client = None
        self.pendentes = deque()
        self.contagem = Counter()
        self.via = Counter()  # por qual broker cada evento foi confirmado
        self._lock = threading.Lock()
        self._parar = threading.Event()
        self._prazo = 0.0
        self._ultimo_teste_casa = 0.0
        self._threads = []

    # ---------- eventos ----------
    def novo_evento(self):
        self.seq += 1
        status = random.choices(list(PESOS), weights=list(PESOS.values()))[0]
        return {
            "event_id": f"evt-{self.run_id}-{self.prefixo}-{self.seq}",
            "sensor_id": self.sensor_id,
            "zone_id": ZONE_IDS[self.zona],
            "metric_type": "river_level_cm",
            "value": round(random.uniform(*FAIXAS[status]), 1),
            "unit": "cm",
            "timestamp": int(time.time() * 1000),
            "status": status,
            "vector_clock": {f"fog_node_{self.zona}": self.seq},
        }

    def _contar(self, chave):
        with self._lock:
            self.contagem[chave] += 1

    # ---------- conexao / failover ----------
    def _abrir(self, i):
        """Conecta no broker i e espera o CONNACK. Devolve o client ou None."""
        nome, host, porta = self.brokers[i]
        conectado = threading.Event()

        def on_connect(client, userdata, flags, reason_code, properties):
            if not reason_code.is_failure:
                conectado.set()

        c = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION2,
            client_id=f"{self.sensor_id}-{nome}-{random.randint(0, 99999)}",
        )
        c.on_connect = on_connect
        try:
            c.connect(host, porta, keepalive=15)
        except (OSError, ValueError):
            return None
        c.loop_start()
        if conectado.wait(CONNECT_TIMEOUT):
            return c
        c.disconnect()
        c.loop_stop()
        return None

    def _fechar(self):
        c, self.client = self.client, None
        if c is not None:
            try:
                c.disconnect()
            except Exception:
                pass
            c.loop_stop()

    def _registrar(self, i):
        anterior = self.ultimo_idx
        self.idx = self.ultimo_idx = i
        if anterior is None or anterior == i:
            return
        de, para = self.brokers[anterior][0], self.brokers[i][0]
        if i == 0:
            self._contar("retornos")
            log(f"[{self.sensor_id}] RETORNO {de} -> {para} (broker da propria regiao voltou)")
        else:
            self._contar("failovers")
            log(f"[{self.sensor_id}] FAILOVER {de} -> {para}")

    def _garantir_conexao(self):
        if self.client is not None and self.client.is_connected():
            return True
        self._fechar()
        n = len(self.brokers)
        for k in range(n):
            i = (self.idx + k) % n
            c = self._abrir(i)
            if c is not None:
                self.client = c
                self._registrar(i)
                return True
        return False

    def _tentar_retorno(self):
        """Fora do broker de casa: de tempos em tempos tenta voltar."""
        if self.idx == 0 or time.monotonic() - self._ultimo_teste_casa < RETORNO_INTERVALO:
            return
        self._ultimo_teste_casa = time.monotonic()
        novo = self._abrir(0)
        if novo is None:
            return
        antigo, self.client = self.client, novo
        self._registrar(0)
        if antigo is not None:
            try:
                antigo.disconnect()
            except Exception:
                pass
            antigo.loop_stop()

    def publicar(self, ev):
        """Publica com QoS 1 e so devolve o nome do broker depois do PUBACK.

        Sem PUBACK, troca de broker e reenvia o MESMO event_id (pode duplicar,
        mas o G2 e os consumidores deduplicam por event_id). None = todos fora.
        """
        topico = f"smartcity/{ev['zone_id']}/{ev['metric_type']}"
        payload = json.dumps(ev)
        n = len(self.brokers)
        for _ in range(2 * n):
            self._tentar_retorno()
            if not self._garantir_conexao():
                return None
            nome = self.brokers[self.idx][0]
            confirmado = False
            try:
                info = self.client.publish(topico, payload, qos=1)
                if info.rc == mqtt.MQTT_ERR_SUCCESS:
                    info.wait_for_publish(timeout=ACK_TIMEOUT)
                    confirmado = info.is_published()
            except (ValueError, RuntimeError):
                confirmado = False
            if confirmado:
                return nome
            self._contar("reenvios")
            self._fechar()
            self.idx = (self.idx + 1) % n
        return None

    # ---------- threads ----------
    def _gerar_loop(self):
        proximo = time.monotonic()
        while not self._parar.wait(max(0.0, proximo - time.monotonic())):
            ev = self.novo_evento()
            with self._lock:
                self.pendentes.append(ev)
                self.contagem["gerados"] += 1
                if len(self.pendentes) > self.buffer_max:
                    self.pendentes.popleft()
                    self.contagem["descartados_buffer"] += 1
            if self.on_gerado:
                self.on_gerado(ev)
            proximo += self.intervalo * random.uniform(0.8, 1.2)

    def _enviar_loop(self):
        while True:
            with self._lock:
                ev = self.pendentes[0] if self.pendentes else None
            if ev is None:
                if self._parar.is_set():
                    break
                time.sleep(0.05)
                continue
            if self._parar.is_set() and time.monotonic() > self._prazo:
                break
            via = self.publicar(ev)
            if via is None:  # todos os brokers fora: guarda no buffer e tenta de novo
                time.sleep(0.5)
                continue
            with self._lock:
                if self.pendentes and self.pendentes[0] is ev:
                    self.pendentes.popleft()
                self.contagem["enviados"] += 1
                self.via[via] += 1
            if self.on_ack:
                self.on_ack(ev, via)

    def iniciar(self):
        for alvo in (self._gerar_loop, self._enviar_loop):
            t = threading.Thread(target=alvo, daemon=True, name=f"{self.sensor_id}-{alvo.__name__}")
            t.start()
            self._threads.append(t)

    def sinalizar_parada(self, drenar=10.0):
        """Para de gerar e da ate 'drenar' segundos para esvaziar o buffer."""
        self._prazo = time.monotonic() + drenar
        self._parar.set()

    def aguardar(self):
        for t in self._threads:
            t.join(timeout=60)
        self._fechar()
        return len(self.pendentes)  # eventos que ficaram sem enviar

    def resumo(self):
        with self._lock:
            return {"contagem": dict(self.contagem), "via": dict(self.via), "pendentes": len(self.pendentes)}


# ---------- linha de comando ----------
def somar(sensores):
    total, via, pend = Counter(), Counter(), 0
    for s in sensores:
        r = s.resumo()
        total.update(r["contagem"])
        via.update(r["via"])
        pend += r["pendentes"]
    return total, via, pend


def imprimir_stats(sensores):
    total, via, pend = somar(sensores)
    log(
        f"gerados={total['gerados']} enviados={total['enviados']} pendentes={pend} "
        f"reenvios={total['reenvios']} failovers={total['failovers']} retornos={total['retornos']} "
        f"via={dict(via)}"
    )


def main():
    ap = argparse.ArgumentParser(description="Simula sensores das 3 regioes, com failover entre brokers")
    ap.add_argument("--sensores", type=int, default=2, help="sensores por zona (padrao 2)")
    ap.add_argument("--intervalo", type=float, default=2.0, help="segundos entre eventos de cada sensor (padrao 2)")
    ap.add_argument("--duracao", type=float, default=0, help="segundos de simulacao (0 = ate Ctrl+C)")
    ap.add_argument("--zonas", default=",".join(ZONAS), help="zonas simuladas, separadas por virgula")
    ap.add_argument("--stats", type=float, default=5, help="intervalo do resumo na tela, em segundos")
    args = ap.parse_args()

    zonas = [z.strip() for z in args.zonas.split(",") if z.strip()]
    invalidas = [z for z in zonas if z not in ZONE_IDS]
    if invalidas:
        raise SystemExit(f"Zona(s) desconhecida(s): {invalidas}. Use: {ZONAS}")

    parar = threading.Event()
    signal.signal(signal.SIGINT, lambda *_: parar.set())
    signal.signal(signal.SIGTERM, lambda *_: parar.set())

    run_id = int(time.time())  # ids unicos entre execucoes
    sensores = [Sensor(z, n, args.intervalo, run_id) for z in zonas for n in range(1, args.sensores + 1)]
    modo = "EXTERNO (127.0.0.1)" if modo_externo() else "Docker (haproxy-*)"
    log(f"{len(sensores)} sensores em {zonas}, 1 evento a cada ~{args.intervalo}s cada | modo {modo}")
    for s in sensores:
        s.iniciar()

    fim = time.monotonic() + args.duracao if args.duracao else None
    while not parar.wait(args.stats):
        imprimir_stats(sensores)
        if fim and time.monotonic() >= fim:
            break

    log("Encerrando: enviando o que sobrou no buffer...")
    for s in sensores:
        s.sinalizar_parada(drenar=10)
    sobras = sum(s.aguardar() for s in sensores)

    total, via, _ = somar(sensores)
    print("\nResumo final")
    for z in zonas:
        via_z = Counter()
        for s in sensores:
            if s.zona == z:
                via_z.update(s.resumo()["via"])
        print(f"  {z:7s}: {sum(via_z.values()):4d} confirmados  via {dict(via_z)}")
    print(
        f"  total  : gerados={total['gerados']} enviados={total['enviados']} sem_envio={sobras} "
        f"reenvios={total['reenvios']} failovers={total['failovers']} retornos={total['retornos']}"
    )


if __name__ == "__main__":
    main()
=======

# EXTERNO=1 -> roda fora do Docker, usando as portas publicadas no computador.
EXTERNO = os.getenv("EXTERNO", "0") == "1"

PORTAS_EXTERNAS = {
    "norte": 1883,
    "sul": 1884,
    "centro": 1885,
}

ZONE_IDS = {
    "norte": "zona-norte-jf",
    "sul": "zona-sul-jf",
    "centro": "zona-centro-jf",
}

ZONAS = tuple(ZONE_IDS.keys())

# Quantidade de eventos normais.
QTD = int(os.getenv("QTD", "49"))

# Identificador único por execução, evitando colisões na deduplicação.
RUN = os.getenv("RUN_ID", str(int(time.time())))

if QTD < 1:
    raise ValueError("QTD deve ser pelo menos 1")


# Clientes MQTT indexados pelo nome da região.
clientes = {}


def endereco(zona):
    """Retorna o endereço do Mosquitto da região indicada."""
    if zona not in ZONE_IDS:
        raise ValueError(f"Zona desconhecida: {zona}")

    if EXTERNO:
        return "localhost", PORTAS_EXTERNAS[zona]

    return f"mosquitto-{zona}", 1883


def evento(i, zona, status="NORMAL"):
    """Monta um evento conforme o contrato definido em events.py."""
    if zona not in ZONE_IDS:
        raise ValueError(f"Zona desconhecida: {zona}")

    return {
        "event_id": f"evt-{RUN}-{i}",
        "sensor_id": f"sensor-rio-{zona}-{i % 10:02d}",
        "zone_id": ZONE_IDS[zona],
        "metric_type": "river_level_cm",
        "value": 100.0 + i,
        "unit": "cm",
        "timestamp": int(time.time() * 1000),
        "status": status,
    }


def conectar_host(zona):
    """Conecta um cliente MQTT ao broker da região."""
    host, port = endereco(zona)

    cliente = criar_cliente(
        f"sensores-{zona}-{RUN}",
        persistente=False,
    )

    # mqtt_utils.conectar realiza novas tentativas caso o broker
    # ainda não esteja disponível.
    conectar(cliente, host, port=port)

    cliente.loop_start()

    print(
        f"Conectado ao broker {zona}: {host}:{port}",
        flush=True,
    )

    return cliente


def conectar_brokers():
    """Mantém um cliente independente para cada região."""
    for zona in ZONAS:
        clientes[zona] = conectar_host(zona)


def publicar(zona, topico, payload):
    """Publica com QoS 1 e verifica a confirmação do MQTT."""
    if zona not in clientes:
        raise RuntimeError(f"Cliente MQTT da região {zona} não conectado")

    info = clientes[zona].publish(
        topico,
        payload,
        qos=1,
    )

    if info.rc != 0:
        raise RuntimeError(
            f"Falha ao enfileirar publicação em {zona}: código {info.rc}"
        )

    info.wait_for_publish(timeout=5)

    if not info.is_published():
        raise TimeoutError(
            f"Publicação não confirmada em {zona}: {topico}"
        )


def pub(ev):
    """Publica telemetria local ou alerta crítico encaminhável pelas bridges."""
    zona = next(
        (
            nome
            for nome, zone_id in ZONE_IDS.items()
            if zone_id == ev["zone_id"]
        ),
        None,
    )

    if zona is None:
        raise ValueError(
            f"zone_id sem região correspondente: {ev['zone_id']}"
        )

    if ev["status"] == "CRITICAL_ALERT":
        # As bridges encaminham city/+/alerts/#.
        topico = (
            f"city/{ev['zone_id']}/alerts/{ev['metric_type']}"
        )
    else:
        topico = (
            f"city/{ev['zone_id']}/telemetry/{ev['metric_type']}"
        )

    print(
        f"Enviando {ev['event_id']} [{ev['status']}] "
        f"para {zona} ({topico})",
        flush=True,
    )

    publicar(
        zona,
        topico,
        json.dumps(ev, ensure_ascii=False),
    )


def executar():
    eventos_por_indice = {}

    try:
        conectar_brokers()

        # =====================================================
        # 1. EVENTOS NORMAIS DISTRIBUÍDOS ENTRE AS TRÊS REGIÕES
        # =====================================================

        for i in range(1, QTD + 1):
            zona = ZONAS[(i - 1) % len(ZONAS)]

            ev = evento(i, zona)

            eventos_por_indice[i] = ev

            pub(ev)

        # =====================================================
        # 2. IDENTIFICA UM EVENTO DO SUL PARA TESTAR DUPLICIDADE
        # =====================================================

        evento_sul = next(
            (
                ev
                for ev in eventos_por_indice.values()
                if ev["zone_id"] == ZONE_IDS["sul"]
            ),
            None,
        )

        # Se QTD for pequeno e nenhum evento tiver ido para o Sul,
        # cria um evento adicional para essa região.
        if evento_sul is None:
            evento_sul = evento(QTD + 1, "sul")
            pub(evento_sul)

        # =====================================================
        # 3. ALERTA CRÍTICO
        # =====================================================

        print(
            "\nEnviando alerta crítico para testar prioridade...",
            flush=True,
        )

        alerta = evento(
            QTD + 1000,
            "sul",
            "CRITICAL_ALERT",
        )

        pub(alerta)

        # =====================================================
        # 4. EVENTO DUPLICADO
        # =====================================================

        print(
            "\nReenviando evento já publicado no Sul...",
            flush=True,
        )

        # Reutiliza exatamente o mesmo evento:
        # mesmo event_id, sensor_id, timestamp e zone_id.
        pub(evento_sul)

        # =====================================================
        # 5. MENSAGENS INVÁLIDAS
        # =====================================================

        topico_invalido = (
            f"city/{ZONE_IDS['sul']}/telemetry/river_level_cm"
        )

        print(
            "\nEnviando INVALIDO (texto solto)...",
            flush=True,
        )

        publicar(
            "sul",
            topico_invalido,
            "lixo{",
        )

        print(
            "Enviando INVALIDO (campos faltando)...",
            flush=True,
        )

        publicar(
            "sul",
            topico_invalido,
            json.dumps({
                "event_id": "x",
                "invalid": True,
            }),
        )

    finally:
        # Encerra todos os clientes que conseguiram ser criados.
        for cliente in clientes.values():
            try:
                cliente.disconnect()
            finally:
                cliente.loop_stop()

        clientes.clear()

        print("\nSensores finalizaram.", flush=True)


if __name__ == "__main__":
    executar()
>>>>>>> teste
