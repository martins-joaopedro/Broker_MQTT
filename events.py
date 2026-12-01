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


def _texto_nao_vazio(valor):
    return isinstance(valor, str) and bool(valor.strip())


def evento_valido(evento) -> bool:
    """Valida estrutura e tipos sem impor formato específico ao timestamp."""
    if not isinstance(evento, dict) or not all(campo in evento for campo in CAMPOS):
        return False

    for campo in ("event_id", "sensor_id", "zone_id", "metric_type", "unit"):
        if not _texto_nao_vazio(evento[campo]):
            return False

    if not isinstance(evento["status"], str) or evento["status"] not in PRIO:
        return False

    valor = evento["value"]
    if isinstance(valor, bool) or not isinstance(valor, (int, float)):
        return False
    if isinstance(valor, float) and not math.isfinite(valor):
        return False

    timestamp = evento["timestamp"]
    if isinstance(timestamp, bool) or not isinstance(timestamp, (str, int, float)):
        return False
    if isinstance(timestamp, str) and not timestamp.strip():
        return False
    if isinstance(timestamp, float) and not math.isfinite(timestamp):
        return False

    return True