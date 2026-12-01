import unittest
from datetime import timezone
from app.core import normalize_event


class NormalizationTests(unittest.TestCase):
    def setUp(self):
        self.event = {"event_id": "evt1", "order_id": "order1", "courier_id": "c1",
                      "event_type": "delivered", "event_time": "2026-11-20T12:30:00+03:00"}

    def test_timezone_is_normalized_to_utc(self):
        event = normalize_event(self.event)
        self.assertEqual(event["event_time"].isoformat(), "2026-11-20T09:30:00+00:00")
        self.assertEqual(event["event_time"].tzinfo, timezone.utc)

    def test_missing_id_rejected(self):
        event = {**self.event, "event_id": ""}
        with self.assertRaises(ValueError):
            normalize_event(event)

    def test_naive_timestamp_rejected(self):
        event = {**self.event, "event_time": "2026-11-20T12:30:00"}
        with self.assertRaises(ValueError):
            normalize_event(event)

    def test_wrong_event_type_rejected(self):
        event = {**self.event, "event_type": "unknown"}
        with self.assertRaises(ValueError):
            normalize_event(event)


if __name__ == "__main__":
    unittest.main()
