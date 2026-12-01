"""Демонстратор: события перемешаны, есть повторы и опоздания."""
import json
import os
from datetime import datetime, time, timedelta, timezone
from confluent_kafka import Producer


def main():
    today = datetime.now(timezone.utc).date()
    yesterday = today - timedelta(days=1)
    def at(day, h, m):
        return datetime.combine(day, time(h, m), tzinfo=timezone.utc).isoformat()
    def event(number, order, kind, ts):
        return {"event_id": f"demo-{today}-{number:03}",
                "order_id": f"demo-{today}-order-{order}",
                "courier_id": "courier-07", "event_type": kind, "event_time": ts}

    a = event(1, 101, "delivered", at(yesterday, 23, 30))
    b = event(2, 102, "delivered", at(yesterday, 22, 15))
    c = event(3, 103, "delivered", at(yesterday, 21, 40))
    d = event(4, 104, "delivered", at(today, 0, 5))
    e = event(5, 105, "delivered", at(today, 0, 15))
    f = event(6, 106, "delivered", at(today, 0, 30))
    g = event(7, 107, "picked_up", at(today, 0, 20))
    h = event(8, 104, "delivered", at(today, 0, 5))  # новый ID, но прежний заказ + статус
    invalid = event(9, 108, "delivered", "not-a-timestamp")  # некорректное время
    # События намеренно не отсортированы по времени возникновения.
    examples = [d, b, c, a, e, g, h, f, a, invalid]  # 2 дубля и 1 ошибка
    producer = Producer({"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP", "redpanda:9092"),
                         "acks": "all", "enable.idempotence": True})
    errors = []
    def delivery_report(err, msg):
        if err is not None:
            errors.append(str(err))
    for item in examples:
        producer.produce(os.getenv("TOPIC", "deliveries"),
                         key=item["order_id"],
                         value=json.dumps(item, ensure_ascii=False).encode("utf-8"),
                         on_delivery=delivery_report)
        producer.poll(0)
    pending = producer.flush(30)
    if pending or errors:
        raise RuntimeError(f"Неподтверждённые сообщения: {pending}; ошибки: {errors}")
    print("Отправлено 10 сообщений: 7 корректных уникальных событий, 2 повтора и 1 ошибка.")
    print("Ожидается: 3 доставки вчера и 3 сегодня по UTC; одно picked_up.")
    print("Повторный запуск в те же UTC-сутки должен оставлять 7 событий в БД.")


if __name__ == "__main__":
    main()
