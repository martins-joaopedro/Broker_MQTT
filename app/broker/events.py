"""Contrato e validação dos eventos recebidos pelos brokers MQTT."""

import math

PRIO = {
    "CRITICAL_ALERT": 0,
    "WARNING": 1,
    "NORMAL": 2,
}

CAMPOS = (
    "event_id",
    "sensor_id",
    "zone_id",
    "metric_type",
    "value",
    "unit",
    "timestamp",
    "status",
)

# Caracteres que quebram (ou alteram) um tópico MQTT
_PROIBIDOS_NO_TOPICO = set("+#/\x00")
_MAX_SEGMENTO = 128


def _texto_nao_vazio(valor):
    return isinstance(valor, str) and bool(valor.strip())


def segmento_valido(valor) -> bool:
    """Valor que pode virar UM nível de tópico (sem wildcard nem '/').

    zone_id e metric_type entram em entrega/{zone_id}/{metric_type};
    zone_id e sensor_id entram em ack/{zone_id}/{sensor_id}.
    """
    return (
        _texto_nao_vazio(valor)
        and len(valor) <= _MAX_SEGMENTO
        and not (set(valor) & _PROIBIDOS_NO_TOPICO)
    )


def motivo_invalido(evento):
    """Devolve None se o evento é válido, ou o motivo (vai no ACK REJECTED e no DLQ)."""
    if not isinstance(evento, dict):
        return "nao_e_objeto"

    for campo in CAMPOS:
        if campo not in evento:
            return f"campo_ausente:{campo}"

    for campo in ("event_id", "unit"):
        if not _texto_nao_vazio(evento[campo]):
            return f"campo_invalido:{campo}"

    for campo in ("sensor_id", "zone_id", "metric_type"):
        if not segmento_valido(evento[campo]):
            return f"campo_invalido:{campo}"

    if not isinstance(evento["status"], str) or evento["status"] not in PRIO:
        return "campo_invalido:status"

    valor = evento["value"]
    if isinstance(valor, bool) or not isinstance(valor, (int, float)):
        return "campo_invalido:value"
    if isinstance(valor, float) and not math.isfinite(valor):
        return "campo_invalido:value"

    timestamp = evento["timestamp"]
    if isinstance(timestamp, bool) or not isinstance(timestamp, (str, int, float)):
        return "campo_invalido:timestamp"
    if isinstance(timestamp, str) and not timestamp.strip():
        return "campo_invalido:timestamp"
    if isinstance(timestamp, float) and not math.isfinite(timestamp):
        return "campo_invalido:timestamp"

    return None


def evento_valido(evento) -> bool:
    return motivo_invalido(evento) is None