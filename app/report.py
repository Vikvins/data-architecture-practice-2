"""Проверка агрегатов и мониторинга (SQL по сохранённым событиям)."""
import os
import psycopg


def display(label, rows):
    print(f"\n{label}")
    for row in rows:
        print("  " + " | ".join(str(value) for value in row))


def main():
    with psycopg.connect(os.environ["POSTGRES_DSN"]) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT event_date, deliveries FROM v_daily_deliveries ORDER BY event_date")
            display("Суточный отчёт по event-time (UTC):", cur.fetchall())
            cur.execute("SELECT received_last_60m, late_over_10m FROM v_live_60m")
            display("Мониторинг полученных за 60 минут (processing-time):", cur.fetchall())
            cur.execute("SELECT count(*) FROM delivery_events")
            print("\nУникальных событий в PostgreSQL:", cur.fetchone()[0])
            cur.execute("SELECT count(*) FROM duplicate_events")
            print("Повторных сообщений (по уникальным Kafka offset):", cur.fetchone()[0])
            cur.execute("SELECT count(*) FROM ingest_errors")
            print("Некорректных сообщений:", cur.fetchone()[0])


if __name__ == "__main__":
    main()
