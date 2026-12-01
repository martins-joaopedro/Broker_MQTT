"""Contrato de dados: campos obrigatórios, prioridades e validação."""
import math

PRIO = {
    "CRITICAL_ALERT": 0,
    "WARNING": 1,
    "NORMAL": 2,
}

CAMPOS = [
    "event_id",
    "sensor_id",
    "zone_id",
    "metric_type",
    "value",
    "unit",
    "timestamp",
    "status",
]

TEXTOS = ("event_id", "sensor_id", "zone_id", "metric_type", "unit")


def evento_valido(evento) -> bool:
    if not isinstance(evento, dict):
        return False
    if not all(campo in evento for campo in CAMPOS):
        return False
    if not isinstance(evento["status"], str) or evento["status"] not in PRIO:
        return False
    for campo in TEXTOS:
        if not isinstance(evento[campo], str) or not evento[campo]:
            return False
    # G7 faz contas com `value` e janelas com `timestamp`: precisam ser números de verdade
    v = evento["value"]
    if isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v):
        return False
    t = evento["timestamp"]
    if isinstance(t, bool) or not isinstance(t, int):
        return False
    if "vector_clock" in evento and not isinstance(evento["vector_clock"], dict):
        return False
    return True
