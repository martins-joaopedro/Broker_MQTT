"""Contrato de dados: campos obrigatórios, prioridades e validação."""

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


def evento_valido(evento) -> bool:
    if not isinstance(evento, dict):
        return False
    if not all(campo in evento for campo in CAMPOS):
        return False
    if evento["status"] not in PRIO:
        return False
    if not isinstance(evento["event_id"], str) or not evento["event_id"]:
        return False
    return True
