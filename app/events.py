"""Contrato de dados: campos obrigatorios, prioridades e validacao."""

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


def segmento_valido(valor) -> bool:
    """Valores que viram parte de um topico MQTT (sensor_id, metric_type): texto nao vazio,
    sem '/', '+', '#' nem nulo. Sem isso, um payload malicioso poderia escolher o topico de saida."""
    return isinstance(valor, str) and bool(valor) and not any(c in valor for c in "/+#\x00")


def evento_valido(evento) -> bool:
    if not isinstance(evento, dict):
        return False
    if not all(campo in evento for campo in CAMPOS):
        return False
    if not isinstance(evento["status"], str) or evento["status"] not in PRIO:
        return False
    if not isinstance(evento["event_id"], str) or not evento["event_id"]:
        return False
    return segmento_valido(evento["sensor_id"]) and segmento_valido(evento["metric_type"])
