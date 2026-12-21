import argparse
import json
import shutil
import tempfile
import unittest
from datetime import date, datetime, timezone
from pathlib import Path
from unittest.mock import patch

from catalysts import archive_news, classify, counts, event_returns
from run_daily import begin, remote_json


class PipelineTest(unittest.TestCase):
    def test_uncertain_catalysts_and_lookahead(self):
        as_of = datetime(2026, 12, 12, tzinfo=timezone.utc)
        title = "Company raises full year guidance"
        category, significance, direction = classify(title)
        self.assertEqual((category, significance, direction), ("earnings", "major", "positive"))
        self.assertEqual(classify("Company announces quarterly earnings date")[1:], ("candidate", "uncertain"))
        first = {"symbol":"NYSE:A", "source_id":"1", "title":title, "day":"2026-12-08",
                 "published":"2026-12-08T13:00:00+00:00", "first_seen":"2026-12-08T20:00:00+00:00",
                 "category":category, "significance":significance, "direction":direction}
        duplicate = {**first, "source_id":"2"}
        future_capture = {**first, "symbol":"NYSE:B", "first_seen":"2026-12-12T22:00:00+00:00"}
        archive = archive_news([], [first, duplicate, future_capture])
        self.assertEqual(len(archive), 2)
        self.assertEqual(counts(archive, as_of)["NYSE:A"]["catalyst_positive_7d"], 1)
        self.assertNotIn("NYSE:B", counts(archive, as_of))

    def test_price_performance_requires_comparable_session_prices(self):
        end = datetime(2026, 12, 10, 22, tzinfo=timezone.utc)
        story = {"symbol":"NYSE:A", "significance":"major",
                 "published":"2026-12-09T20:00:00+00:00", "first_seen":"2026-12-09T22:00:00+00:00"}
        sessions = [(f"2026-12-{day:02}", datetime(2026, 12, day, 21, tzinfo=timezone.utc)) for day in (9, 10)]
        closes = {"2026-12-09":{"NYSE:A":("20", "19")}, "2026-12-10":{"NYSE:A":("22", "20")}}
        self.assertEqual(event_returns([story], end, closes, sessions), {"NYSE:A":10})
        closes["2026-12-10"]["NYSE:A"] = ("11", "10")
        self.assertEqual(event_returns([story], end, closes, sessions), {})
        self.assertEqual(event_returns([story], end, {"2026-12-10": closes["2026-12-10"]}, sessions), {})

    @unittest.skipUnless(shutil.which("rclone"), "rclone is required for the recovery test")
    def test_partial_news_keeps_stock_checkpoint_for_backup(self):
        with tempfile.TemporaryDirectory() as temporary:
            remote = Path(temporary) / "daily"
            remote.mkdir()
            started = datetime(2026, 12, 18, 21, tzinfo=timezone.utc)
            day = started.date()
            month = day.replace(day=1)
            run = day.isoformat()
            receipt = f"{remote}/runs/{run}.json"
            args = argparse.Namespace(remote=str(remote), mode="primary", summary=None)

            def stocks(symbols, advanced, records, checkpoint):
                if not records:
                    records["NYSE:A"] = {"name":"A", "close":20, "market_cap_basic":16_000_000,
                                         "observed_at":started.isoformat()}
                    checkpoint("stocks", records)

            def recoverable_news(symbols, records, checkpoint):
                if not records:
                    records["NYSE:A"] = {"status":"failed_request", "articles":[]}
                    checkpoint("news", records)
                    return "429"
                records["NYSE:A"]["status"] = "confirmed_no_news"
                checkpoint("news", records)
                return None

            with patch("run_daily.discover", return_value=(["NYSE:A"], 1, {})) as discovery, \
                 patch("run_daily.probe_fields", return_value=[]), patch("run_daily.collect_stocks", side_effect=stocks), \
                 patch("run_daily.collect_news", side_effect=recoverable_news), patch("run_daily.market_summary", return_value={}):
                with self.assertRaisesRegex(RuntimeError, "requires recovery"):
                    begin(args, started, day, month, run, receipt)
                self.assertIsNone(remote_json(receipt))
                self.assertIsNotNone(remote_json(f"{remote}/pending/{run}/stocks.json"))
                args.mode = "backup"
                begin(args, started, day, month, run, receipt)
                self.assertEqual(discovery.call_count, 1)
            self.assertEqual(remote_json(receipt)["news_coverage"], {"confirmed_no_news": 1})

    @unittest.skipUnless(shutil.which("rclone"), "rclone is required for the publishing test")
    def test_daily_backup_uses_verified_snapshot(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            remote = root / "daily"
            remote.mkdir()
            summary = root / "summary.md"
            args = argparse.Namespace(remote=str(remote), mode="primary", summary=summary)
            started = datetime(2026, 12, 18, 21, tzinfo=timezone.utc)
            trading_day = date(2026, 12, 18)
            month = trading_day.replace(day=1)
            snapshot = trading_day.isoformat()
            receipt = f"{remote}/runs/{snapshot}.json"

            def stocks(symbols, advanced, records, checkpoint):
                records["NYSE:A"] = {"name":"A", "close":20, "market_cap_basic":16_000_000,
                                     "observed_at":started.isoformat()}
                checkpoint("stocks", records)

            def news(symbols, records, checkpoint):
                records.update({symbol:{"status":"confirmed_no_news", "articles":[]} for symbol in symbols})
                checkpoint("news", records)
                return None

            with patch("run_daily.discover", return_value=(["NYSE:A"], 1, {})), \
                 patch("run_daily.probe_fields", return_value=[]), patch("run_daily.collect_stocks", side_effect=stocks), \
                 patch("run_daily.collect_news", side_effect=news), patch("run_daily.market_summary", return_value={}):
                begin(args, started, trading_day, month, snapshot, receipt)
            recorded = remote_json(receipt)
            self.assertEqual(recorded["ticker_count"], 1)
            self.assertEqual(recorded["news_coverage"], {"confirmed_no_news": 1})
            pointer = json.loads((remote / "2026-12" / "current.json").read_text())
            bundle = remote / "2026-12" / "revisions" / pointer["revision"]
            self.assertTrue((bundle / "2026_12_Nano_Mid.parquet").exists())
            self.assertTrue((bundle / "news.json").exists())
            self.assertIn("Private Drive verified", summary.read_text())
            Path(receipt).unlink()
            args.mode = "backup"
            with patch("run_daily.discover", side_effect=AssertionError("backup collected again")):
                begin(args, started, trading_day, month, snapshot, receipt)
            self.assertEqual(remote_json(receipt), recorded)
            self.assertEqual(len(list((remote / "2026-12" / "revisions").iterdir())), 1)


if __name__ == "__main__":
    unittest.main()
