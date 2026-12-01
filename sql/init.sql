-- Для учебной модели событие "picked_up" и "delivered" может быть один раз на заказ.
-- Такая бизнес-уникальность дополняет защиту по event_id.
CREATE TABLE IF NOT EXISTS delivery_events (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id TEXT NOT NULL UNIQUE,
    order_id TEXT NOT NULL,
    courier_id TEXT NOT NULL,
    event_type TEXT NOT NULL CHECK (event_type IN ('picked_up', 'delivered')),
    event_time TIMESTAMPTZ NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    payload JSONB NOT NULL,
    UNIQUE (order_id, event_type)
);
CREATE INDEX IF NOT EXISTS delivery_events_time_idx ON delivery_events(event_time);
CREATE INDEX IF NOT EXISTS delivery_events_received_idx ON delivery_events(received_at);

-- Ошибочные сообщения не теряются молча, но не попадают в бизнес-агрегаты.
CREATE TABLE IF NOT EXISTS ingest_errors (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    kafka_partition INTEGER NOT NULL,
    kafka_offset BIGINT NOT NULL,
    reason TEXT NOT NULL,
    payload TEXT NOT NULL,
    logged_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (kafka_partition, kafka_offset)
);

CREATE TABLE IF NOT EXISTS duplicate_events (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    kafka_partition INTEGER NOT NULL,
    kafka_offset BIGINT NOT NULL,
    event_id TEXT NOT NULL,
    reason TEXT NOT NULL,
    logged_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (kafka_partition, kafka_offset)
);

-- Суточный отчёт по дате фактического события, независимо от момента поступления.
CREATE OR REPLACE VIEW v_daily_deliveries AS
SELECT (event_time AT TIME ZONE 'UTC')::date AS event_date,
       count(*) FILTER (WHERE event_type = 'delivered') AS deliveries
FROM delivery_events
GROUP BY (event_time AT TIME ZONE 'UTC')::date;

-- Оперативный мониторинг: сколько сообщений принято за последний час.
CREATE OR REPLACE VIEW v_live_60m AS
SELECT count(*) AS received_last_60m,
       count(*) FILTER (WHERE received_at - event_time > interval '10 minutes') AS late_over_10m
FROM delivery_events
WHERE received_at >= now() - interval '60 minutes';
