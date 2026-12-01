"""Проверка входных событий и преобразование времени (чистые функции)."""
from datetime import datetime, timezone

ALLOWED_TYPES = {"picked_up", "delivered"}


def normalize_event(payload: dict) -> dict:
    if not isinstance(payload, dict):
        raise ValueError("Событие должно быть объектом JSON")
    event = {}
    for name in ("event_id", "order_id", "courier_id", "event_type", "event_time"):
        value = payload.get(name)
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"Не заполнено строковое поле {name}")
        event[name] = value.strip()
    if event["event_type"] not in ALLOWED_TYPES:
        raise ValueError("Неизвестный event_type")
    try:
        ts = datetime.fromisoformat(event["event_time"].replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError("Некорректный event_time (ISO-8601)") from exc
    if ts.tzinfo is None or ts.utcoffset() is None:
        raise ValueError("event_time должен включать часовой пояс")
    event["event_time"] = ts.astimezone(timezone.utc)
    return event
