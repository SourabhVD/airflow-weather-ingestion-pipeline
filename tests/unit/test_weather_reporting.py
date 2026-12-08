import csv
import unittest
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace

from include.weather_utils.audit import build_audit_record, persist_audit_record
from include.weather_utils.callbacks import pipeline_failure_callback, retry_callback
from include.weather_utils.reconciliation import build_summary


class TestWeatherReporting(unittest.TestCase):
    def setUp(self):
        self.cities = [{"city": "Seattle"}, {"city": "Dallas"}]
        self.stats = {"rows_written": 0, "duplicates_skipped": 2}
        self.ti = SimpleNamespace(dag_id="weather_ingestion", task_id="extract_weather",
                                  run_id="run1", map_index=1, try_number=2)

    def test_duplicates_count_as_success(self):
        result = build_summary(self.cities, iter(self.cities), self.stats)
        self.assertEqual(result["pipeline_status"], "SUCCESS")

    def test_missing_city(self):
        result = build_summary(self.cities, self.cities[:1],
                               {"rows_written": 1, "duplicates_skipped": 0})
        self.assertEqual(result["failed_cities"], ["Dallas"])
        self.assertEqual(result["pipeline_status"], "PARTIAL FAILURE")

    def test_missing_load(self):
        result = build_summary(self.cities, self.cities, None)
        self.assertIsNone(result["rows_written"])
        self.assertEqual(result["pipeline_status"], "LOAD STATS UNAVAILABLE")

    def test_all_failed(self):
        self.assertEqual(build_summary(self.cities, [], None)["failed_city_count"], 2)

    def test_missing_config(self):
        self.assertEqual(build_summary(None, None, None)["pipeline_status"], "CONFIG UNAVAILABLE")

    def test_audit_replay(self):
        run = SimpleNamespace(start_date=datetime.now(timezone.utc), run_type="manual")
        record = build_audit_record(build_summary(self.cities, self.cities, self.stats), run, self.ti)
        with TemporaryDirectory() as directory:
            path = Path(directory) / "audit.csv"
            persist_audit_record(record, path)
            persist_audit_record(record, path)
            with path.open(newline="", encoding="utf-8") as stream:
                rows = list(csv.DictReader(stream))
            self.assertEqual(len(rows), 1)
            self.assertEqual(float(rows[0]["success_rate"]), 100)

    def test_callback_logs(self):
        ctx = {"task_instance": self.ti, "run_id": "run1", "exception": TimeoutError()}
        with self.assertLogs(level="WARNING") as events:
            retry_callback(ctx)
            pipeline_failure_callback(ctx)
        self.assertEqual([r.levelname for r in events.records], ["WARNING", "ERROR"])
        self.assertIn("map_index=1", events.output[0])
