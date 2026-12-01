
import json
import os
import time

from mqtt_utils import conectar, criar_cliente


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
