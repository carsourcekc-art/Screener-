"""Rate limiting and recovery tests using the pinned real adapter, mocked HTTP and clock."""
from copy import deepcopy
from datetime import datetime, timezone
from email.utils import format_datetime
import io
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
import zipfile

from requests import Response
from requests.exceptions import Timeout
import source
from ticker_news import read_ticker, retry_after_seconds
import github_native
from run_daily import TYPES


class Clock:
    def __init__(self):
        self.elapsed = 0
        self.waits = []

    def monotonic(self):
        return self.elapsed

    def time(self):
        return 1800000000 + self.elapsed

    def sleep(self, seconds):
        self.waits.append(seconds)
        self.elapsed += seconds


def response(code=200, headers=None, items=()):
    r = Response()
    r.status_code = code
    r.headers.update(headers or {})
    r._content = json.dumps({"items": list(items)}).encode()
    return r


class NewsReliabilityTest(unittest.TestCase):
    def setUp(self):
        self.clock = Clock()
        self.results = {}
        self.saved = []
        self.calls = []
        self.addCleanup(patch.stopall)
        patch("source.time", self.clock).start()
        patch("source.random.uniform", return_value=0.5).start()

    def checkpoint(self, name, data):
        self.assertEqual(name, "news")
        self.saved.append(deepcopy(data))

    def run_collection(self, symbols, responses):
        responses = iter(responses)
        def get(url, **kwargs):
            self.calls.append((self.clock.elapsed, url.split("symbol=")[-1]))
            result = next(responses)
            if isinstance(result, Exception):
                raise result
            return result
        with patch("tradingview_scraper.symbols.news.requests.get", side_effect=get), patch("builtins.print"):
            return source.collect_news(symbols, self.results, self.checkpoint)

    def test_http_retry_after_both_formats_and_invalid(self):
        now = datetime(2026, 12, 29, tzinfo=timezone.utc)
        self.assertEqual(retry_after_seconds("45"), 45)
        self.assertEqual(retry_after_seconds(format_datetime(now), now), 0)
        later = datetime(2026, 12, 29, 0, 1, tzinfo=timezone.utc)
        self.assertEqual(retry_after_seconds(format_datetime(later), now), 60)
        for value in ("bad", "nan", "inf", None):
            self.assertIsNone(retry_after_seconds(value))

    def test_real_adapter_preserves_rate_limit_header(self):
        with patch("tradingview_scraper.symbols.news.requests.get", return_value=response(429, {"Retry-After": "90"})):
            item = read_ticker("NASDAQ:AAPL")[0]
        self.assertEqual((item["status"], item["detail"], item["retry_after"]), ("http_error", "429", 90))

    def test_retry_after_pacing_and_recovery(self):
        symbols = ["NASDAQ:AAPL", "NASDAQ:MSFT", "NYSE:IBM"]
        self.assertIsNone(self.run_collection(symbols, [response(), response(429, {"Retry-After": "90"}), response(), response()]))
        self.assertEqual([s for _, s in self.calls], [symbols[0], symbols[1], symbols[1], symbols[2]])
        times = [t for t, _ in self.calls]
        self.assertGreaterEqual(times[1]-times[0], 0.75)
        self.assertGreaterEqual(times[2]-times[1], 90)
        self.assertGreaterEqual(times[3]-times[2], 1.5)
        self.assertTrue(all(x["status"] == "confirmed_no_news" for x in self.results.values()))
        self.assertIn("retry_not_before", self.saved[0][symbols[1]])

    def test_exponential_jitter_bounded_retry_and_resume(self):
        symbols = ["NASDAQ:AAPL", "NASDAQ:MSFT", "NYSE:IBM"]
        self.assertEqual(self.run_collection(symbols, [response(), *[response(429)]*4]), "429")
        self.assertEqual(len(self.calls), 5)
        self.assertEqual([b-a for a,b in zip([t for t,_ in self.calls][1:], [t for t,_ in self.calls][2:])], [30.5,60.5,120.5])
        self.assertEqual(self.results[symbols[0]]["status"], "confirmed_no_news")
        self.assertEqual(self.results[symbols[1]]["status"], "failed_request")
        self.assertNotIn(symbols[2], self.results)
        persisted = self.saved[-1]
        self.results = deepcopy(persisted)
        self.calls.clear()
        self.assertIsNone(self.run_collection(symbols, [response(), response()]))
        self.assertEqual([s for _,s in self.calls], symbols[1:])
        self.assertGreaterEqual(self.clock.time(), persisted[symbols[1]]["retry_not_before"])

    def test_long_retry_after_checkpoints_without_early_request(self):
        with patch("source.NEWS_BUDGET", 120):
            self.assertEqual(self.run_collection(["NASDAQ:AAPL"], [response(429, {"Retry-After":"3600"})]), "news_budget")
            self.assertEqual(len(self.calls), 1)
            self.assertEqual(self.results["NASDAQ:AAPL"]["retry_not_before"], 1800003600)
            self.assertEqual(self.run_collection(["NASDAQ:AAPL"], []), "news_budget")
            self.assertEqual(len(self.calls), 1)

    def test_auth_denial_is_not_retried(self):
        for code in (401,403):
            self.calls.clear()
            self.assertEqual(self.run_collection(["NASDAQ:AAPL", "NYSE:IBM"], [response(code)]), str(code))
            self.assertEqual(len(self.calls), 1)
            self.assertEqual(self.saved[-1]["NASDAQ:AAPL"]["status"], "failed_request")

    def test_transient_timeout_and_server_error(self):
        self.assertIsNone(self.run_collection(["NASDAQ:AAPL"], [Timeout("timeout"), response(503), response()]))
        self.assertEqual([t for t,_ in self.calls], [0,2.5,7.0])

    def test_unsupported_exchange_isolated_not_broad_outage(self):
        symbols = ["NYSEARCA:A", "NYSEARCA:B", "NYSEARCA:C", "NASDAQ:AAPL"]
        self.assertIsNone(self.run_collection(symbols, [response()]))
        self.assertEqual(len(self.calls),1)
        self.assertEqual(self.results[symbols[0]]["status"], "failed_request")
        self.assertEqual(self.results[symbols[-1]]["status"], "confirmed_no_news")

    def test_full_size_4903_symbols_and_schema(self):
        symbols = [f"NASDAQ:TEST{i}" for i in range(4903)]
        self.assertIsNone(self.run_collection(symbols, [response()]*len(symbols)))
        self.assertEqual(len(self.calls), 4903)
        self.assertEqual(len(self.results), 4903)
        self.assertAlmostEqual(self.clock.elapsed, 3676.5)
        self.assertEqual(len(TYPES), 179)

    def test_real_headline_fields_unchanged(self):
        item = {"title":"Test headline", "storyPath":"/news/test/", "published":1700000000,
                "source":"Test provider", "id":"id", "publisherUrl":"https://example.com/story"}
        self.assertIsNone(self.run_collection(["NASDAQ:AAPL"], [response(items=[item])]))
        article = self.results["NASDAQ:AAPL"]["articles"][0]
        self.assertEqual((article["title"],article["publisher"],article["url"],article["day"]),
                         ("Test headline","Test provider","https://example.com/story","2023-11-14"))

    def test_artifact_restore_reuses_successes(self):
        snapshot = "2026-12-29"
        records = {"NASDAQ:AAPL":{"status":"confirmed_no_news","articles":[]},
                   "NASDAQ:MSFT":{"status":"failed_request","articles":[]}}
        raw = io.BytesIO()
        with zipfile.ZipFile(raw,"w") as archive:
            archive.writestr(f"{snapshot}/news.json",json.dumps(records))
            archive.writestr(f"{snapshot}/stocks.json",json.dumps({"NASDAQ:AAPL":{"close":100}}))
        def download(*args, stdout, **kwargs):
            stdout.write(raw.getvalue())
        artifacts = {"artifacts":[{"name":f"tradingview-recovery-{snapshot}-1-1","id":1,"expired":False,"created_at":"2026-12-29"}]}
        with TemporaryDirectory() as tmp, patch("github_native.gh",return_value=json.dumps(artifacts)), patch("github_native.subprocess.run",side_effect=download):
            root = Path(tmp)
            github_native.resume_checkpoint("owner/repo", snapshot, root)
            self.results = json.loads((root/"pending"/snapshot/"news.json").read_text())
            self.assertEqual(json.loads((root/"pending"/snapshot/"stocks.json").read_text()), {"NASDAQ:AAPL":{"close":100}})
        self.assertIsNone(self.run_collection(["NASDAQ:AAPL","NASDAQ:MSFT","NYSE:IBM"],[response(),response()]))
        self.assertEqual([s for _,s in self.calls], ["NASDAQ:MSFT","NYSE:IBM"])


if __name__ == "__main__":
    unittest.main()
