"""TradingView collection using the existing stock and news adapters."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
import time
from urllib.error import HTTPError, URLError

from catalysts import classify
from ticker_news import read_ticker
from universe import DISCOVERY_COLUMNS, discover, exclusion, request_scan

FIELDS = dict(line.split("=", 1) for line in Path(__file__).with_name("fields.txt").read_text().splitlines() if line)
ADVANCED = {
    "cash_f_operating_activities_fq": "operating_cash_flow_quarterly",
    "free_cash_flow_fq": "free_cash_flow_quarterly",
    "capital_expenditures_fq": "capital_expenditures_quarterly",
    "short_interest": "short_interest_shares",
    "short_interest_pct_of_float": "short_interest_percent_float",
    "short_interest_days_to_cover": "days_to_cover",
    "institutional_ownership": "institutional_ownership",
    "insider_ownership": "insider_ownership",
}

INDEXES = {"AMEX:SPY":"SPY", "NASDAQ:QQQ":"QQQ", "AMEX:DIA":"DIA", "AMEX:IWM":"IWM", "CBOE:VIX":"VIX"}
SECTORS = {f"AMEX:{s}": n for s, n in {
    "XLB":"Materials", "XLC":"Communication services", "XLE":"Energy", "XLF":"Financials",
    "XLI":"Industrials", "XLK":"Technology", "XLP":"Consumer staples", "XLRE":"Real estate",
    "XLU":"Utilities", "XLV":"Health care", "XLY":"Consumer discretionary",
}.items()}


def report(stage, done, total):
    if done == total or done % 300 < 12:
        print(f"{stage}: {done}/{total}", flush=True)


def checked_scan(columns, symbols):
    for attempt in range(3):
        try:
            _, records = request_scan(columns, symbols=symbols, count=len(symbols))
            return records
        except HTTPError as exc:
            if exc.code not in {500, 502, 503, 504} or attempt == 2:
                raise
        except (URLError, TimeoutError):
            if attempt == 2:
                raise
        time.sleep(2 ** attempt)


def collect_stocks(symbols, advanced, records, checkpoint):
    columns = list(dict.fromkeys([*FIELDS, *DISCOVERY_COLUMNS]))
    pending = [symbol for symbol in symbols if symbol not in records]
    changed = []
    for start in range(0, len(pending), 100):
        batch = pending[start:start + 100]
        rows = checked_scan(columns, batch)
        if set(rows) != set(batch):
            rows.update(checked_scan(columns, list(set(batch) - set(rows))))
        if set(rows) != set(batch):
            raise RuntimeError(f"Missing stock response for {len(set(batch) - set(rows))} eligible listings")
        drift = [symbol for symbol, row in rows.items() if exclusion(symbol, row)]
        changed.extend(drift)
        for symbol in drift:
            rows.pop(symbol)
        if advanced and rows:
            enrichment = checked_scan(advanced, list(rows))
            for symbol, row in enrichment.items():
                rows[symbol].update(row)
        stamp = datetime.now(timezone.utc).isoformat()
        for row in rows.values():
            row["observed_at"] = stamp
        records.update(rows)
        checkpoint("stocks", records)
        report("Stock data", min(start + 100, len(pending)), len(pending))
    if changed:
        raise RuntimeError(f"Universe changed during collection for {len(changed)} listings; restart discovery.")


def probe_fields(symbol):
    supported = []
    for field in ADVANCED:
        try:
            checked_scan([field], [symbol])
            supported.append(field)
        except HTTPError as exc:
            if exc.code not in {400, 422}:
                raise
    return supported


def collect_news(symbols, results, checkpoint):
    blocked = None
    for index, workers in enumerate((12, 6)):
        pending = [symbol for symbol in symbols if symbol not in results or
                   (index and results[symbol]["status"] == "failed_request")]
        with ThreadPoolExecutor(max_workers=workers) as pool:
            for offset in range(0, len(pending), workers):
                group = pending[offset:offset + workers]
                for symbol, items in zip(group, pool.map(read_ticker, group), strict=True):
                    seen = datetime.now(timezone.utc)
                    status = items[0]["status"]
                    articles = []
                    for item in items:
                        if item["status"] != "ok":
                            continue
                        published = datetime.fromisoformat(item["published_at"])
                        if published > seen:
                            continue
                        category, significance, direction = classify(item["title"])
                        exchange, ticker = symbol.split(":", 1)
                        articles.append(dict(symbol=symbol, ticker=ticker, exchange=exchange,
                            title=item["title"], publisher=item.get("publisher") or "",
                            url=item.get("publisher_url") or item["url"], source_url=item["url"],
                            source_id=item.get("source_id") or item["url"].rstrip("/"), published=published.isoformat(),
                            first_seen=seen.isoformat(), day=published.date().isoformat(),
                            category=category, significance=significance, direction=direction))
                    if status == "http_error" and items[0].get("detail") in {"401", "403", "429"}:
                        blocked = items[0]["detail"]
                    results[symbol] = {
                        "status": ("headlines" if articles else "confirmed_no_news" if
                                   status == "no_complete_cards" else "failed_request"),
                        "articles": articles,
                    }
                if (offset + len(group)) % 120 == 0 or offset + len(group) == len(pending) or blocked:
                    checkpoint("news", results)
                    report("News", len(results), len(symbols))
                if blocked:
                    return blocked
    return None


def number(value):
    try:
        parsed = Decimal(str(value))
        return parsed if parsed.is_finite() else None
    except InvalidOperation:
        return None


def positive(value):
    return value if value is not None and value > 0 else None


def capitalization(row):
    value = positive(number(row.get("market_cap_basic")))
    quality = "provider" if value else "estimated"
    if value is None:
        price = positive(number(row.get("close")))
        shares = positive(number(row.get("total_shares_outstanding_fundamental")))
        value = price * shares if price and shares else None
    if value is None:
        return "", "unresolved", None
    for label, upper in (("Nano", 50_000_000), ("Micro", 300_000_000), ("Small", 2_000_000_000),
                         ("Mid", 10_000_000_000), ("Large", 200_000_000_000)):
        if value < upper:
            return label, quality, value
    return "Mega", quality, value


def market_summary(stocks):
    try:
        market = checked_scan(["change", "close"], list(INDEXES | SECTORS))
    except (OSError, ValueError):
        market = {}
    ordered = sorted(((SECTORS[key], row["change"]) for key, row in market.items()
                      if key in SECTORS and number(row["change"]) is not None), key=lambda pair: pair[1])
    advances = Counter("advance" if value > 0 else "decline" if value < 0 else "flat"
                       for row in stocks.values() if (value := number(row.get("change"))) is not None)
    return {
        "indexes": {name: market.get(symbol, {}) for symbol, name in INDEXES.items()},
        "sector_changes": dict(ordered),
        "leading_sectors": list(reversed([pair for pair in ordered if pair[1] > 0][-3:])),
        "lagging_sectors": [pair for pair in ordered if pair[1] < 0][:3], "breadth": advances,
    }
