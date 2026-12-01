"""Kafka/Redpanda -> PostgreSQL: at-least-once + идемпотентная запись."""
import json
import logging
import os
import time

import psycopg
from psycopg.types.json import Jsonb
from confluent_kafka import Consumer, KafkaException
from app.core import normalize_event

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
LOG = logging.getLogger("processor")


def save_message(conn, message):
    """Транзакция БД завершается раньше коммита Kafka offset."""
    raw = message.value().decode("utf-8", errors="replace")
    with conn.transaction():
        with conn.cursor() as cur:
            try:
                payload = json.loads(raw)
                event = normalize_event(payload)
            except (ValueError, json.JSONDecodeError) as exc:
                cur.execute("""
                    INSERT INTO ingest_errors(kafka_partition,kafka_offset,reason,payload)
                    VALUES (%s,%s,%s,%s)
                    ON CONFLICT(kafka_partition,kafka_offset) DO NOTHING
                """, (message.partition(), message.offset(), str(exc), raw))
                return "invalid"

            cur.execute("""
                INSERT INTO delivery_events(event_id,order_id,courier_id,event_type,event_time,payload)
                VALUES (%s,%s,%s,%s,%s,%s)
                ON CONFLICT DO NOTHING RETURNING event_id
            """, (event["event_id"], event["order_id"], event["courier_id"],
                  event["event_type"], event["event_time"], Jsonb(payload)))
            if cur.fetchone():
                return "inserted"

            cur.execute("""
                SELECT event_id FROM delivery_events
                WHERE event_id=%s OR (order_id=%s AND event_type=%s)
                LIMIT 1
            """, (event["event_id"], event["order_id"], event["event_type"]))
            prior = cur.fetchone()
            reason = "event_id" if prior and prior[0] == event["event_id"] else "order_id + event_type"
            cur.execute("""
                INSERT INTO duplicate_events(kafka_partition,kafka_offset,event_id,reason)
                VALUES (%s,%s,%s,%s)
                ON CONFLICT(kafka_partition,kafka_offset) DO NOTHING
            """, (message.partition(), message.offset(), event["event_id"], reason))
            return "duplicate"


def connect_db(dsn):
    while True:
        try:
            return psycopg.connect(dsn, autocommit=True)
        except psycopg.OperationalError as exc:
            LOG.warning("БД недоступна (%s), повтор через 3 секунды", exc)
            time.sleep(3)


def main():
    consumer = Consumer({"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP", "redpanda:9092"),
                         "group.id": "p2-deliveries-v1",
                         "auto.offset.reset": "earliest",
                         "enable.auto.commit": False,
                         "enable.auto.offset.store": False})
    consumer.subscribe([os.getenv("TOPIC", "deliveries")])
    dsn = os.environ["POSTGRES_DSN"]
    conn = connect_db(dsn)
    LOG.info("Готов к обработке. Offset подтверждается только после COMMIT PostgreSQL")
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                LOG.warning("Kafka: %s", msg.error())
                continue
            while True:
                try:
                    result = save_message(conn, msg)
                    break
                except psycopg.Error as exc:
                    LOG.error("Сбой БД: %s; повтор сообщения без подтверждения offset", exc)
                    try:
                        conn.close()
                    except Exception:
                        pass
                    time.sleep(2)
                    conn = connect_db(dsn)
            # Сохраняем offset и подтверждаем синхронно только после записи в БД.
            # Если подтверждение не удалось, сообщение при рестарте может повториться;
            # ограничения UNIQUE делают повторную запись идемпотентной.
            consumer.store_offsets(message=msg)
            consumer.commit(asynchronous=False)
            LOG.info("partition=%s offset=%s: %s", msg.partition(), msg.offset(), result)
    except KeyboardInterrupt:
        LOG.info("Остановка")
    finally:
        conn.close()
        consumer.close()


if __name__ == "__main__":
    main()
