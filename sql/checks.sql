SELECT event_date, deliveries FROM v_daily_deliveries ORDER BY event_date;
SELECT * FROM v_live_60m;
SELECT event_type, count(*) AS distinct_events FROM delivery_events GROUP BY event_type ORDER BY event_type;
SELECT reason, count(*) AS duplicates FROM duplicate_events GROUP BY reason ORDER BY reason;
SELECT count(*) AS invalid_messages FROM ingest_errors;
