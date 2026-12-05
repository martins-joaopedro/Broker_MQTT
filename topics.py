"""Contrato de tópicos ("filas lógicas") do G2 no SmartCity-FogNet.

ATENÇÃO: em MQTT um tópico NÃO é uma fila. A "fila" de um grupo é a fila de sessão que o
broker (EMQX) mantém para o client_id dele quando a sessão é persistente (clean_session=False)
e a assinatura é QoS 1. Logo, "fila específica de um grupo" =
    filtros de tópico do grupo + client_id fixo + sessão persistente + QoS 1.
Cada grupo recebe a SUA cópia (fan-out): se o G3 cai, a fila do G3 cresce e a do G7 não é afetada.

Famílias de filas:
    sensores   city/{zona}/telemetry/{metric}, city/{zona}/alerts/critical   (sensores -> G2)
               entrega/{zona}/telemetry/{metric}, entrega/{zona}/alerts/critical   (G2 -> grupos)
    atuadores  city/{zona}/actuators/{id} (comando), .../{id}/status (estado)
    falha      city/{zona}/sensors/{id}/status (Last Will), city/{zona}/dead-letter/{motivo}
"""

PREFIXO_ENTREGA = "entrega"


# ---------------------------------------------------------------- ENTRADA (sensores -> G2)
def entrada_telemetria(zone_id, metric_type):
    return f"city/{zone_id}/telemetry/{metric_type}"


def entrada_alerta(zone_id):
    return f"city/{zone_id}/alerts/critical"


def topico_de_entrada(evento):
    """Onde um sensor publica o evento: CRITICAL_ALERT vai para alerts/critical."""
    if evento["status"] == "CRITICAL_ALERT":
        return entrada_alerta(evento["zone_id"])
    return entrada_telemetria(evento["zone_id"], evento["metric_type"])


# O G2 assina QUALQUER zona: um sensor em failover publica no broker de outra região.
# Só estes dois filtros: nada de "#" (pegaria status, comandos de atuador e a própria saída).
FILTROS_ENTRADA_G2 = ("city/+/telemetry/+", "city/+/alerts/critical")


# ---------------------------------------------------------------- SAÍDA (G2 -> grupos)
def topico_de_entrega(evento, prefixo=PREFIXO_ENTREGA):
    """Todo evento válido sai UMA vez: crítico em .../alerts/critical, o resto em .../telemetry/{metric}."""
    if evento["status"] == "CRITICAL_ALERT":
        return f"{prefixo}/{evento['zone_id']}/alerts/critical"
    return f"{prefixo}/{evento['zone_id']}/telemetry/{evento['metric_type']}"


# ---------------------------------------------------------------- ATUADORES
def atuador_comando(zone_id, actuator_id):
    return f"city/{zone_id}/actuators/{actuator_id}"


def atuador_status(zone_id, actuator_id):
    return f"city/{zone_id}/actuators/{actuator_id}/status"


# ---------------------------------------------------------------- FALHA
def sensor_status(zone_id, sensor_id):
    """Retido: ONLINE publicado pelo sensor, OFFLINE pelo Last Will quando ele some."""
    return f"city/{zone_id}/sensors/{sensor_id}/status"


def dead_letter(zone_id, motivo):
    """motivo: invalido | duplicado | descartado. (O G2 ainda NÃO publica aqui: próximo passo.)"""
    return f"city/{zone_id}/dead-letter/{motivo}"


# ---------------------------------------------------------------- PERFIS DOS GRUPOS
# (filtro, qos). client_id de cada conexão: "{GRUPO}-{regiao}" (fixo, sessão persistente).
PERFIS = {
    "G3": {  # Timeseries: guarda tudo que o G2 entrega
        "assina": [("entrega/+/telemetry/+", 1), ("entrega/+/alerts/critical", 1)],
    },
    "G7": {  # CEP + atuadores: telemetria e alertas, mais quem está vivo (sensores e atuadores)
        "assina": [("entrega/+/telemetry/+", 1), ("entrega/+/alerts/critical", 1),
                   ("city/+/sensors/+/status", 1), ("city/+/actuators/+/status", 1)],
    },
    "G8": {  # Dashboard / Chaos: alertas, estado dos componentes e dead-letter
        "assina": [("entrega/+/alerts/critical", 1), ("city/+/sensors/+/status", 1),
                   ("city/+/actuators/+/status", 1), ("city/+/dead-letter/#", 0)],
    },
    "ATUADOR": {  # Sirenes, cancelas: só os comandos (um nível depois de actuators)
        "assina": [("city/+/actuators/+", 1)],
    },
}

TIPO_ENTREGA_TELEMETRIA = "entrega_telemetria"
TIPO_ENTREGA_ALERTA = "entrega_alerta"
TIPOS_EVENTO = (TIPO_ENTREGA_TELEMETRIA, TIPO_ENTREGA_ALERTA)  # carregam JSON de evento (têm event_id)


def classificar(topico):
    """Devolve (tipo, zona) a partir do tópico. tipo='desconhecido' se não é de nenhuma fila."""
    p = topico.split("/")
    if p[0] == PREFIXO_ENTREGA and len(p) == 4:
        if p[2] == "telemetry":
            return TIPO_ENTREGA_TELEMETRIA, p[1]
        if p[2] == "alerts" and p[3] == "critical":
            return TIPO_ENTREGA_ALERTA, p[1]
    elif p[0] == "city" and len(p) >= 4:
        zona, familia = p[1], p[2]
        if familia == "telemetry" and len(p) == 4:
            return "entrada_telemetria", zona
        if familia == "alerts" and len(p) == 4 and p[3] == "critical":
            return "entrada_alerta", zona
        if familia == "sensors" and len(p) == 5 and p[4] == "status":
            return "status_sensor", zona
        if familia == "actuators" and len(p) == 4:
            return "comando_atuador", zona
        if familia == "actuators" and len(p) == 5 and p[4] == "status":
            return "status_atuador", zona
        if familia == "dead-letter" and len(p) == 4:
            return "dead_letter", zona
    return "desconhecido", (p[1] if len(p) > 1 else "?")


def casa(filtro, topico):
    """Casamento de filtro MQTT (+ um nível, # o resto). Usado nos testes."""
    f, t = filtro.split("/"), topico.split("/")
    for i, parte in enumerate(f):
        if parte == "#":
            return True
        if i >= len(t) or (parte != "+" and parte != t[i]):
            return False
    return len(f) == len(t)