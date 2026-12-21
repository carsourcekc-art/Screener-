import csv
import json
import shutil
import tempfile
import unittest
from datetime import date, datetime
from pathlib import Path

import pyarrow as pa
from pyarrow import parquet

from monthly import prepare_month, read_rows, trading_date
from publish import publish


TYPES = {
    "trading_date": pa.string(),
    "snapshot_id": pa.string(),
    "security_id": pa.string(),
    "collected_at": pa.string(),
    "market_cap_category": pa.string(),
    "close": pa.decimal128(20, 8),
    "headline": pa.string(),
}


class MonthlyTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)

    def snapshot(self, session, capture_id, stocks):
        path = self.root / "snapshot.csv"
        with path.open("w", encoding="utf-8", newline="") as target:
            writer = csv.writer(target)
            writer.writerow(TYPES)
            for symbol, category, close, headline in stocks:
                writer.writerow([session, capture_id, symbol, f"{session}T21:31:00-06:00", category, close, headline])
        return path

    def test_pair_growth_exact_values_and_rollover(self):
        stocks = [
            ("0007", "Nano", "1.00000001", 'Report, "Q4"\nheadline'),
            ("BIG", "Mega", "1000000000.00000001", "NA"),
            ("UNKNOWN", "", "", ""),
        ]
        ids = [stock[0] for stock in stocks]
        first = self.root / "first"
        second = self.root / "second"
        january = self.root / "january"
        prepare_month(self.snapshot("2026-12-30", "daily-30", stocks), ids, TYPES, first)
        manifest = prepare_month(self.snapshot("2026-12-31", "daily-31", stocks), ids, TYPES, second, first)
        self.assertEqual([data["rows"] for data in manifest["files"].values()], [2, 2, 2])
        csv_path = second / "2026_12_Nano_Mid.csv"
        csv_rows = list(read_rows(csv_path, list(TYPES)))
        table = parquet.read_table(csv_path.with_suffix(".parquet"))
        self.assertEqual(table["security_id"].to_pylist(), ["0007", "0007"])
        self.assertEqual(str(table["close"][0].as_py()), csv_rows[0]["close"])
        self.assertEqual(table["headline"][0].as_py(), csv_rows[0]["headline"])
        self.assertEqual(parquet.read_table(second / "2026_12_Large_Mega.parquet")["headline"][0].as_py(), "NA")
        self.assertIsNone(parquet.read_table(second / "2026_12_Unresolved.parquet")["close"][0].as_py())
        self.assertEqual(len(list(read_rows(first / csv_path.name, list(TYPES)))), 1)
        result = prepare_month(self.snapshot("2027-01-04", "daily-04", stocks), ids, TYPES, january)
        self.assertEqual(result["month"], "2027_01")
        self.assertEqual(result["files"]["Nano_Mid"]["rows"], 1)

    def test_repeat_and_distinct_manual_snapshot(self):
        stocks = [("A", "Small", "1", "")]
        first = self.root / "first"
        repeat = self.root / "repeat"
        manual = self.root / "manual"
        snapshot = self.snapshot("2026-12-18", "daily", stocks)
        before = prepare_month(snapshot, ["A"], TYPES, first)
        after = prepare_month(snapshot, ["A"], TYPES, repeat, first)
        self.assertEqual(before, after)
        self.snapshot("2026-12-18", "manual", stocks)
        after = prepare_month(snapshot, ["A"], TYPES, manual, repeat)
        self.assertEqual(after["files"]["Nano_Mid"]["rows"], 2)

    def test_incomplete_or_changed_replay_does_not_publish(self):
        initial = self.root / "initial"
        blocked = self.root / "blocked"
        snapshot = self.snapshot("2026-12-18", "daily", [("A", "Small", "1", "")])
        prepare_month(snapshot, ["A"], TYPES, initial)
        with self.assertRaisesRegex(ValueError, "1 missing"):
            prepare_month(snapshot, ["A", "B"], TYPES, blocked, initial)
        self.snapshot("2026-12-18", "daily", [("A", "Small", "2", "")])
        with self.assertRaisesRegex(ValueError, "conflicting"):
            prepare_month(snapshot, ["A"], TYPES, blocked, initial)
        self.assertFalse(blocked.exists())

    def test_bad_typed_cell_or_corrupt_previous_does_not_publish(self):
        initial = self.root / "initial"
        blocked = self.root / "blocked"
        snapshot = self.snapshot("2026-12-18", "daily", [("A", "Small", "1", "")])
        prepare_month(snapshot, ["A"], TYPES, initial)
        self.snapshot("2026-12-21", "daily-21", [("A", "Small", "wrong", "")])
        with self.assertRaises(pa.ArrowInvalid):
            prepare_month(snapshot, ["A"], TYPES, blocked, initial)
        with (initial / "2026_12_Nano_Mid.csv").open("ab") as file:
            file.write(b"bad")
        with self.assertRaisesRegex(ValueError, "checksum"):
            prepare_month(snapshot, ["A"], TYPES, blocked, initial)
        self.assertFalse(blocked.exists())

    def test_six_am_in_central_standard_and_daylight_time(self):
        for timestamp, expected in [
            ("2027-01-01T11:59:59+00:00", date(2026, 12, 31)),
            ("2027-01-01T12:00:00+00:00", date(2027, 1, 1)),
            ("2027-07-01T10:59:59+00:00", date(2027, 6, 30)),
            ("2027-07-01T11:00:00+00:00", date(2027, 7, 1)),
        ]:
            self.assertEqual(trading_date(datetime.fromisoformat(timestamp)), expected)

    @unittest.skipUnless(shutil.which("rclone"), "rclone required for publishing tests")
    def test_rclone_publish_verifies_files_and_skips_invalid_bundle(self):
        initial = self.root / "initial"
        remote = self.root / "remote"
        pending = self.root / "pending"
        snapshot = self.snapshot("2026-12-18", "daily", [("A", "Small", "1", "")])
        prepare_month(snapshot, ["A"], TYPES, initial)
        revision = publish(initial, str(remote))
        self.assertEqual(publish(initial, str(remote)), revision)
        result = remote / "2026-12"
        pointer = result / "current.json"
        self.assertEqual(json.loads(pointer.read_text())["revision"], revision)
        self.assertEqual(len(list((result / "revisions").iterdir())), 1)
        self.snapshot("2026-12-21", "daily-21", [("A", "Small", "2", "")])
        prepare_month(snapshot, ["A"], TYPES, pending, initial)
        (pending / "2026_12_Nano_Mid.csv").write_text("incorrect")
        with self.assertRaisesRegex(ValueError, "Checksum"):
            publish(pending, str(remote))
        self.assertEqual(json.loads(pointer.read_text())["revision"], revision)


if __name__ == "__main__":
    unittest.main()
