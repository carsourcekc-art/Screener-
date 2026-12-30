"""Run, resume and publish the daily TradingView stock and headline capture."""
import argparse
from collections import Counter
import csv
from hashlib import sha256
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_EVEN, localcontext
import json
from pathlib import Path
import re
import subprocess
from urllib.error import URLError

import pandas_market_calendars as calendars
import pyarrow as pa

from archive_github import archive_bundle, check_archive
from catalysts import archive_news, counts, event_returns
from monthly import CENTRAL, file_hash, prepare_month, trading_date
from publish import publish, rclone
from source import (ADVANCED, FIELDS, capitalization, checked_scan, collect_news, collect_stocks,
                    discover, market_summary, number, positive, probe_fields, report)

TEXT = {"name", "description", "exchange", "sector", "industry", "type", "typespecs", "country"}
LITE_ALIASES = {
    "name": "ticker", "description": "company", "market_cap_basic": "market_cap",
    "total_shares_outstanding_fundamental": "shares_outstanding",
    "float_shares_outstanding": "float_shares", "Value.Traded": "dollar_volume",
    "relative_volume_10d_calc": "relative_volume_10d", "revenue_fq": "quarter_revenue",
    "gross_profit_fq": "quarter_gross_profit", "last_annual_eps": "annual_eps_diluted",
    "ADX": "adx_14", "RSI": "rsi_14_wilder",
    "close[1]": "previous_close", "change|240": "performance_4_hours",
    "price_52_week_high": "high_52_week", "price_52_week_low": "low_52_week",
}
EXTRA = ["atr_pct", "return_1d", "average_daily_dollar_volume", "distance_from_52_week_high",
         "cash_to_debt", "cash_runway_months", "relative_strength_qqq", "relative_strength_sector",
         "short_interest_change", "short_interest_report_date", "short_volume_ratio",
         "insider_purchase_value", "insider_sale_value", "insider_net_buying_value", "institutional_ownership_change",
         "shares_change_30d", "shares_change_90d", "shares_change_365d", "estimate_revision",
         "free_cash_flow_margin_quarterly", "price_performance_since_catalyst"]
COUNT_FIELDS = tuple(f"catalyst_{direction}_{days}d" for days in (7, 30, 60, 90) for direction in ("positive", "negative"))
TYPES = {name: pa.string() for name in ("trade_date", "snapshot_id", "security_id", "collected_at", "market_cap_category",
        "market_cap_quality", "capture_timing", "news_status", "type", "typespecs", "country", "is_primary")}
TYPES.update({LITE_ALIASES.get(field, field): pa.string() if field in TEXT else pa.decimal128(38, 10) for field in FIELDS})
TYPES.update({field: pa.string() if field in {"isin", "share_class", "financial_currency"} else pa.decimal128(38, 10)
              for field in [*ADVANCED.values(), *EXTRA]})
TYPES.update({field: pa.int32() for field in COUNT_FIELDS})


def key(month):
    return month.strftime("%Y-%m")


def joined(base, suffix):
    return base + ("" if base.endswith(":") else "/") + suffix


def read_json(path):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def write_json(path, value):
    target = path.with_suffix(".tmp")
    target.write_text(json.dumps(value, ensure_ascii=False, separators=(",", ":")) + "\n", encoding="utf-8")
    target.replace(path)


def remote_json(path):
    try:
        return json.loads(rclone("cat", path).stdout)
    except subprocess.CalledProcessError as exc:
        if exc.returncode not in {3, 4}:
            raise RuntimeError("Private Drive read failed") from None
        return None


def restore(remote, month, destination, supplemental_only=False):
    folder = joined(remote, key(month))
    pointer = remote_json(f"{folder}/current.json")
    if pointer is None:
        return None
    revision = pointer.get("revision", "")
    if pointer.get("month") != month.strftime("%Y_%m") or not re.fullmatch(r"[0-9a-f]{64}", revision):
        raise RuntimeError("Invalid monthly publication pointer")
    origin = f"{folder}/revisions/{revision}"
    if supplemental_only:
        raw_manifest = rclone("cat", f"{origin}/manifest.json").stdout
        if sha256(raw_manifest).hexdigest() != revision:
            raise RuntimeError("Previous Drive news manifest did not match its pointer")
        supplemental = json.loads(raw_manifest)["supplemental"]
        records = {}
        for name in ("news", "regular_closes", "news_coverage"):
            filename = f"{name}.json"
            if filename in supplemental:
                data = rclone("cat", f"{origin}/{filename}").stdout
                if sha256(data).hexdigest() != supplemental[filename]:
                    raise RuntimeError(f"Previous Drive {filename} failed verification")
                records[name] = json.loads(data)
            else:
                records[name] = None
        return records
    rclone("copy", origin, destination)
    if file_hash(destination / "manifest.json") != revision:
        raise RuntimeError("Private Drive manifest did not match the publication pointer")
    manifest = read_json(destination / "manifest.json")
    for name, checksum in manifest["supplemental"].items():
        if name not in {"news.json", "news_coverage.json", "regular_closes.json", "run.json", "run_history.json"} or file_hash(destination / name) != checksum:
            raise RuntimeError("Private Drive supplemental files failed integrity verification")
    return destination


def prune_old_revisions(remote, month, keep):
    revisions = joined(remote, f"{key(month)}/revisions")
    try:
        names = rclone("lsf", "--dirs-only", revisions).stdout.decode().splitlines()
        for entry in names:
            name = entry.rstrip("/")
            if re.fullmatch(r"[0-9a-f]{64}", name) and name not in keep:
                rclone("purge", f"{revisions}/{name}")
    except subprocess.CalledProcessError:
        print("Publication verified. Expired monthly revisions could not be removed.", flush=True)


class Checkpoints:
    def __init__(self, remote, local, snapshot):
        self.remote = joined(remote, f"pending/{snapshot}")
        self.local = local
        local.mkdir()

    def write(self, name, data):
        local = self.local / f"{name}.json"
        write_json(local, data)
        rclone("copyto", "--ignore-times", local, f"{self.remote}/{name}.json")

    def read(self, name, default):
        value = remote_json(f"{self.remote}/{name}.json")
        return default if value is None else value

    def cleanup(self):
        if remote_json(f"{self.remote}/universe.json") is None:
            return
        try:
            rclone("purge", self.remote)
        except subprocess.CalledProcessError:
            print("The published data verified. Temporary recovery files remain.", flush=True)


def value_for_csv(value, field_type):
    if field_type == pa.string():
        return (json.dumps(value, ensure_ascii=False, separators=(",", ":"))
                if isinstance(value, (list, dict)) else "" if value is None else str(value))
    parsed = number(value)
    if parsed is None:
        return ""
    if pa.types.is_integer(field_type):
        return int(parsed)
    limit = field_type.precision - field_type.scale
    if parsed and parsed.adjusted() >= limit:
        return ""
    with localcontext() as context:
        context.prec = field_type.precision + 2
        value = parsed.quantize(Decimal("0.0000000001"), rounding=ROUND_HALF_EVEN)
    return "" if value and value.adjusted() >= limit else format(value, "f")


def metrics(row):
    close = positive(number(row.get("close")))
    debt = positive(number(row.get("total_debt")))
    cash = number(row.get("cash_n_short_term_invest_fq"))
    volume = number(row.get("average_volume_30d_calc"))
    high = positive(number(row.get("price_52_week_high")))
    atr = number(row.get("ATR"))
    fcf = number(row.get("free_cash_flow_fq"))
    revenue = positive(number(row.get("revenue_fq")))
    previous = positive(number(row.get("close[1]")))
    return {
        "atr_pct": atr / close if close and atr is not None else None,
        "return_1d": close / previous - 1 if close and previous else None,
        "average_daily_dollar_volume": close * volume if close and volume is not None else None,
        "distance_from_52_week_high": 100 * (close / high - 1) if close and high else None,
        "cash_to_debt": cash / debt if cash is not None and debt else None,
        "cash_runway_months": 3 * cash / -fcf if cash is not None and cash >= 0 and fcf is not None and fcf < 0 else None,
        "free_cash_flow_margin_quarterly": 100 * fcf / revenue if revenue and fcf is not None else None,
    }


def create_stock_csv(path, trading_day, snapshot, timing, stocks, news, totals, market=None, returns=None):
    market = market or {}
    returns = returns or {}
    qqq = number(market.get("indexes", {}).get("QQQ", {}).get("change"))
    sector_changes = dict(market.get("sector_changes", {}))
    caps = Counter()
    coverage = Counter()
    with path.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=TYPES)
        writer.writeheader()
        for symbol, raw in stocks.items():
            category, quality, amount = capitalization(raw)
            caps[category or "Unresolved"] += 1
            values = {LITE_ALIASES.get(field, field): raw.get(field) for field in FIELDS}
            values.update({key: raw.get(key) for key in ("type", "typespecs", "country", "is_primary")})
            values.update({output: raw.get(field) for field, output in ADVANCED.items()})
            values.update(metrics(raw))
            values["price_performance_since_catalyst"] = returns.get(symbol)
            change = number(raw.get("change"))
            for field, reference in (
                ("relative_strength_qqq", qqq),
                ("relative_strength_sector", number(sector_changes.get(raw.get("sector")))),
            ):
                if change is not None and reference is not None and reference > -100:
                    values[field] = 100 * ((100 + change) / (100 + reference) - 1)
            for price in ("open", "high", "low", "close", "previous_close", "premarket_close", "postmarket_close"):
                if positive(number(values.get(price))) is None:
                    values[price] = None
            news_status = news.get(symbol, {}).get("status", "incomplete_collection")
            values.update({field: totals.get(symbol, {}).get(field, 0) for field in COUNT_FIELDS})
            values.update(trade_date=trading_day.isoformat(), snapshot_id=snapshot, security_id=symbol,
                          collected_at=raw["observed_at"], market_cap_category=category, market_cap_quality=quality,
                          market_cap=amount, capture_timing=timing, news_status=news_status)
            prepared = {field: value_for_csv(values.get(field), kind) for field, kind in TYPES.items()}
            coverage.update(field for field, value in prepared.items() if value != "")
            writer.writerow(prepared)
    return caps, {field: coverage[field] for field in TYPES}


def saved_snapshot(receipt, snapshot):
    return bool(receipt and receipt.get("snapshot_id") == snapshot and
                receipt.get("github_csv") and receipt.get("drive_verified"))


def live_run(args):
    started = datetime.now(timezone.utc)
    trading_day = trading_date(started)
    calendar = calendars.get_calendar("NYSE")
    if calendar.schedule(start_date=trading_day, end_date=trading_day).empty:
        print(f"Market closed for {trading_day}.")
        return
    if not args.remote or not args.remote.endswith((":daily", "/daily")):
        raise RuntimeError("Configure the private TradingView Drive remote with a separate daily folder.")
    check_archive(args.archive_repo)
    rclone("lsd", args.remote.rsplit(":", 1)[0] + ":")
    month = trading_day.replace(day=1)
    daily_id = trading_day.isoformat()
    snapshot = f"{daily_id}-manual-{args.run_id}" if args.mode == "manual_snapshot" else daily_id
    if not re.fullmatch(r"[a-zA-Z0-9_-]+", snapshot):
        raise ValueError("Invalid run ID")
    done_path = joined(args.remote, f"runs/{snapshot}.json")
    previous_receipt = remote_json(done_path)
    if saved_snapshot(previous_receipt, snapshot):
        print(f"Verified run already saved for {snapshot}.")
        return
    begin(args, started, trading_day, month, snapshot, done_path)


def begin(args, started, trading_day, month, snapshot, done_path):
    from tempfile import TemporaryDirectory
    with TemporaryDirectory() as temporary:
        path = Path(temporary)
        state = Checkpoints(args.remote, path / "state", snapshot)
        previous = restore(args.remote, month, path / "previous")
        old_run = read_json(previous / "run.json") if previous else None
        history_path = previous / "run_history.json" if previous else None
        history = read_json(history_path) if history_path and history_path.is_file() else {}
        if old_run:
            history.setdefault(old_run["snapshot_id"], old_run)
        if snapshot in history:
            verified = publish_receipt(args, previous, history[snapshot], done_path)
            save_summary(args, verified)
            state.cleanup()
            return
        universe = state.read("universe", None)
        if universe is None:
            tickers, reviewed, excluded = discover(report)
            if not tickers:
                raise RuntimeError("TradingView returned an empty eligible stock universe")
            if old_run and len(tickers) < old_run["ticker_count"] * .75:
                raise RuntimeError("Eligible universe fell more than 25 percent versus the previous saved run")
            universe = {"tickers": tickers, "reviewed": reviewed, "excluded": excluded}
            state.write("universe", universe)
        tickers = universe["tickers"]
        stocks = state.read("stocks", {})
        advanced = state.read("validated_fields", None)
        if advanced is None:
            advanced = probe_fields()
            state.write("validated_fields", advanced)
        try:
            collect_stocks(tickers, advanced, stocks, state.write)
        except RuntimeError as exc:
            if "Universe changed" in str(exc):
                state.cleanup()
            raise
        news = state.read("news", {})
        benchmark_symbols = ["AMEX:SPY", "NASDAQ:QQQ"]
        blocked = collect_news([*tickers, *benchmark_symbols], news, state.write)
        stats = Counter(news.get(symbol, {}).get("status", "incomplete_collection") for symbol in tickers)
        if stats["incomplete_collection"] or (blocked and stats["failed_request"]):
            print(f"Incomplete news {dict(stats)}; provider status {blocked or 'incomplete'}. Private checkpoints saved.")
            raise RuntimeError("Broad news interruption requires recovery before publication")
        if stats["failed_request"]:
            print(f"Retaining stock records with {stats['failed_request']} isolated news failures after retry.", flush=True)
        if not any(positive(number(row.get("close"))) for row in stocks.values()):
            raise RuntimeError("TradingView returned no usable regular session prices")
        incoming = [story for value in news.values() for story in value["articles"]]
        previous_news = read_json(previous / "news.json") if previous else []
        previous_cover = read_json(previous / "news_coverage.json") if previous else {}
        rolling = []
        old_closes = {}
        archive_coverage = dict(previous_cover)
        previous_closes = previous / "regular_closes.json" if previous else None
        month_closes = read_json(previous_closes) if previous_closes and previous_closes.exists() else {}
        earlier_month = month - timedelta(days=1)
        while earlier_month >= trading_day - timedelta(days=90):
            earlier = restore(args.remote, earlier_month, path / "unused", supplemental_only=True)
            if earlier:
                rolling[:0] = earlier["news"] or []
                old_closes.update(earlier["regular_closes"] or {})
                archive_coverage.update(earlier["news_coverage"] or {})
            earlier_month = earlier_month.replace(day=1) - timedelta(days=1)
        all_news = archive_news([*rolling, *previous_news], incoming)
        current = all_news[len(rolling):]
        end = datetime.now(timezone.utc)
        totals = counts(all_news, end)
        local = started.astimezone(CENTRAL)
        is_delayed = (args.mode in {"backup", "recovery"} or local.date() != trading_day
                      or local.hour * 60 + local.minute >= 21 * 60)
        timing = "delayed" if is_delayed else "as_collected"
        if args.mode == "manual_snapshot":
            timing = "manual"
        recent_sessions = calendars.get_calendar("NYSE").schedule(
            start_date=trading_day - timedelta(days=90), end_date=trading_day)
        session_closes = [(str(day.date()), finish.to_pydatetime())
                          for day, finish in recent_sessions["market_close"].items()]
        if timing == "as_collected" and session_closes and started >= session_closes[-1][1]:
            month_closes[trading_day.isoformat()] = {
                symbol: (str(close), str(prior) if prior is not None else None)
                for symbol, raw in stocks.items()
                if (close := positive(number(raw.get("close")))) is not None
                for prior in [positive(number(raw.get("close[1]")))]
            }
        returns = event_returns(all_news, end, old_closes | month_closes, session_closes)
        market = market_summary(stocks)
        caps, coverage = create_stock_csv(path / "snapshot.csv", trading_day, snapshot, timing, stocks, news, totals, market, returns)
        market["headlines"] = sorted([story for story in incoming if story["symbol"] in benchmark_symbols],
                                     key=lambda story: story["published"], reverse=True)[:3]
        verified_days = {trading_day} | {
            date.fromisoformat(run_id[:10]) for run_id, coverage in archive_coverage.items()
            if re.match(r"^\d{4}-\d{2}-\d{2}", run_id) and coverage and
            set(coverage.values()) <= {"headlines", "confirmed_no_news"}
        }
        history_sessions = {
            str(window): sum(trading_day - timedelta(days=window) < checked <= trading_day for checked in verified_days)
            for window in (7, 30, 60, 90)
        }
        receipt = dict(snapshot_id=snapshot, trading_date=trading_day.isoformat(), started_at=started.isoformat(),
            finished_at=end.isoformat(), runtime_seconds=round((end-started).total_seconds()),
            ticker_count=len(tickers), cap_counts=dict(caps), news_coverage=dict(stats), news_articles=len(current),
            major_articles=sum(story["significance"] == "major" for story in current),
            news_history_earliest=min((story["published"] for story in [*rolling, *current]), default=None),
            news_history_complete=False, news_history_sessions=history_sessions, news_http_stop=blocked, field_coverage=coverage, market=market,
            unsupported_field_candidates=sorted(set(ADVANCED) - set(advanced)), discovery=universe["reviewed"],
            excluded=universe["excluded"], status="complete_with_gaps" if stats["failed_request"] else "complete")
        bundle = path / "bundle"
        manifest = prepare_month(path/"snapshot.csv", tickers, TYPES, bundle, previous)
        previous_cover[snapshot] = {symbol: news.get(symbol, {}).get("status", "incomplete_collection") for symbol in tickers}
        history[snapshot] = receipt
        supplement = {"news.json":current, "news_coverage.json":previous_cover,
                      "regular_closes.json":month_closes, "run.json":receipt, "run_history.json":history}
        for name, value in supplement.items():
            write_json(bundle / name, value)
        manifest["supplemental"] = {name: file_hash(bundle/name) for name in supplement}
        write_json(bundle / "manifest.json", manifest)
        previous_revision = file_hash(previous / "manifest.json") if previous else None
        revision = publish(bundle, args.remote)
        verified = publish_receipt(args, bundle, read_json(bundle / "run.json"), done_path)
        state.cleanup()
        prune_old_revisions(args.remote, month, {revision, previous_revision})
        save_summary(args, verified)
        print(f"Private Drive verified revision {revision}", flush=True)


def publish_receipt(args, bundle, receipt, remote_path):
    """Record success after both required destinations have verified."""
    receipt = {**receipt, "drive_verified": not getattr(args, "github_native", False)}
    if repo := getattr(args, "archive_repo", None):
        history_file = bundle / "run_history.json"
        history = read_json(history_file) if history_file.exists() else {receipt["snapshot_id"]: receipt}
        if getattr(args, "github_native", False):
            receipt["github_csv"] = archive_bundle(bundle, repo, summaries(history, False), with_state=True)
        else:
            receipt["github_csv"] = archive_bundle(bundle, repo, summaries(history))
    verified = bundle.parent / "verified_run.json"
    write_json(verified, receipt)
    rclone("copyto", "--ignore-times", verified, remote_path)
    if remote_json(remote_path) != receipt:
        raise RuntimeError("Private Drive run receipt did not verify")
    return receipt


def summaries(history, drive_verified=True):
    out = ["## Run history", "", "| Trading day | Collected UTC | Stocks | News | Duration in seconds |",
           "| :--- | :--- | ---: | :--- | ---: |"]
    for run in sorted(history.values(), key=lambda value: value["started_at"], reverse=True):
        out.append(f"| {run['trading_date']} | {run['started_at']} | {run['ticker_count']} | "
                   f"{run['news_coverage']} | {run['runtime_seconds']} |")
    recent = max(history.values(), key=lambda value: value["started_at"])
    out += ["", "### Latest capture", "",
            f"* Market caps {recent['cap_counts']}",
            f"* Headlines {recent['news_articles']} and major headlines {recent['major_articles']}",
            f"* News history verified sessions by window {recent['news_history_sessions']}",
            f"* Fields without data {', '.join(name for name,count in recent['field_coverage'].items() if not count) or 'None'}",
            "* Google Drive CSV and Parquet validated" if drive_verified else "* Google Drive publication not yet verified",
            "", "### Market summary", ""]
    market = recent["market"]
    for name, data in market.get("indexes", {}).items():
        if data.get("change") is not None:
            out.append(f"* {name} {data['change']:+.2f}%")
    for label,key in [("Leading sectors","leading_sectors"),("Lagging sectors","lagging_sectors")]:
        if market.get(key):
            out.append(f"* {label} " + ", ".join(f"{name} {change:+.2f}%" for name,change in market[key]))
    for story in market.get("headlines", []):
        cleaned = story["title"].replace("[", "(").replace("]", ")").replace("\n"," ")
        out.append(f"* {cleaned}")
    return "\n".join(out)


def save_summary(args, receipt):
    if args.summary:
        with args.summary.open("a", encoding="utf-8") as out:
            out.write(f"\n## TradingView {receipt['trading_date']}\n\n")
            drive_status = "Private Drive verified" if receipt.get("drive_verified") else "Private Drive not verified"
            out.write(f"Stocks {receipt['ticker_count']} | Runtime {receipt['runtime_seconds']} seconds | {drive_status}\n\n")
            out.write(f"Market caps {receipt['cap_counts']} | News {receipt['news_coverage']}\n\n")
            if receipt.get("github_csv"):
                out.write("GitHub CSV verified.\n\n")
            blanks = sorted(field for field, count in receipt["field_coverage"].items() if count == 0)
            out.write(f"Empty fields ({len(blanks)}) {', '.join(blanks)}\n")
            if receipt.get("news_http_stop"):
                out.write(f"\nTradingView news stopped with HTTP {receipt['news_http_stop']}. Coverage is incomplete.\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--remote")
    parser.add_argument("--archive-repo")
    parser.add_argument("--mode", default="primary", choices=("primary", "backup", "recovery", "manual_snapshot"))
    parser.add_argument("--run-id", default="manual")
    parser.add_argument("--summary", type=Path)
    parser.add_argument("--smoke", action="store_true", help="Check four stock symbols and their headlines without publishing.")
    args = parser.parse_args()
    if args.smoke:
        symbols = ["NASDAQ:AAPL", "NASDAQ:MSFT", "NYSE:IBM", "AMEX:SPY"]
        stocks = checked_scan(["name", "close", "market_cap_basic"], symbols)
        if set(stocks) != set(symbols):
            raise RuntimeError("Expected stock symbols did not all return")
        news = {}
        blocked = collect_news(symbols, news, lambda *_: None)
        print(json.dumps({"stocks":len(stocks), "news":dict(Counter(x["status"] for x in news.values())), "blocked":blocked}))
        if blocked or any(x["status"] == "failed_request" for x in news.values()):
            raise RuntimeError("TradingView headline test incomplete")
        return
    live_run(args)


if __name__ == "__main__":
    try:
        main()
    except (URLError, subprocess.CalledProcessError) as exc:
        raise SystemExit(f"Source or private storage request failed ({type(exc).__name__}): {getattr(exc, 'code', '') or getattr(exc, 'returncode', '') or getattr(exc, 'reason', '')}")
