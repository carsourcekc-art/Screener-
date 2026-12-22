"""TradingView collection using the existing stock and news adapters."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from urllib.error import HTTPError

from catalysts import classify
from ticker_news import read_ticker
from universe import DISCOVERY_COLUMNS, ScanColumnMismatch, discover, exclusion, request_scan

FIELDS = dict(line.split("=", 1) for line in Path(__file__).with_name("fields.txt").read_text().splitlines() if line)
ADVANCED = {
    "cash_f_operating_activities_fq": "quarter_operating_cash_flow",
    "free_cash_flow_fq": "quarter_free_cash_flow",
    "capital_expenditures_fq": "quarter_capex",
    "short_interest": "short_interest_shares",
    "short_interest_pct_of_float": "short_interest_percent_float",
    "short_interest_days_to_cover": "days_to_cover",
    "institutional_ownership": "institutional_ownership",
    "insider_ownership": "insider_ownership",
    "total_assets_fq": "quarter_assets",
    "total_liabilities_fq": "quarter_liabilities",
    "total_equity_fq": "quarter_equity",
    "total_current_assets_fq": "quarter_current_assets",
    "total_current_liabilities_fq": "quarter_current_liabilities",
    "oper_income_fq": "quarter_operating_income",
    "net_income_fq": "quarter_net_income",
    "earnings_per_share_diluted_fq": "quarter_eps_diluted",
    "earnings_per_share_basic_fq": "quarter_eps_basic",
    "cash_f_investing_activities_fq": "quarter_investing_cash_flow",
    "cash_f_financing_activities_fq": "quarter_financing_cash_flow",
    "total_revenue_fy": "annual_revenue",
    "cash_f_operating_activities_fy": "annual_operating_cash_flow",
    "net_income_fy": "annual_net_income",
    "isin": "isin",
    "share_class": "share_class",
    "fundamental_currency": "financial_currency",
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
    _, records = request_scan(columns, symbols=symbols, count=len(symbols))
    return records


def rejected(exc):
    return isinstance(exc, ScanColumnMismatch) or isinstance(exc, HTTPError) and exc.code in {400, 422}


def collect_stocks(symbols, advanced, records, checkpoint):
    core = list(dict.fromkeys([*DISCOVERY_COLUMNS, "name", "exchange", "close", "market_cap_basic"]))
    columns = list(dict.fromkeys([*FIELDS, *core]))
    pending = [symbol for symbol in symbols if symbol not in records]
    changed = []
    supported = list(advanced)
    for start in range(0, len(pending), 100):
        batch = pending[start:start + 100]
        try:
            rows = checked_scan(columns, batch)
        except (HTTPError, ScanColumnMismatch) as exc:
            if not rejected(exc) or columns == core:
                raise
            print("TradingView rejected optional stock fields. Preserving the core capture.", flush=True)
            columns = core
            rows = checked_scan(core, batch)
        missing = [symbol for symbol in batch if symbol not in rows]
        if missing:
            rows.update(checked_scan(columns, missing))
        if set(rows) != set(batch):
            raise RuntimeError(f"Missing stock response for {len(set(batch) - set(rows))} eligible listings")
        identity = ("country", "type", "is_primary", "typespecs")
        drift = [symbol for symbol, row in rows.items()
                 if all(row.get(key) is not None for key in identity) and exclusion(symbol, row)]
        changed.extend(drift)
        for symbol in drift:
            rows.pop(symbol)
        if supported and rows:
            try:
                enrichment = checked_scan(supported, list(rows))
            except (HTTPError, ScanColumnMismatch) as exc:
                if not rejected(exc):
                    raise
                print("TradingView rejected experimental fields. Core stock data retained.", flush=True)
                supported = []
            else:
                for symbol, row in enrichment.items():
                    rows[symbol].update(row)
        stamp = datetime.now(timezone.utc).isoformat()
        for row in rows.values():
            row["observed_at"] = stamp
        records.update(rows)
        if (start + len(batch)) % 500 == 0 or start + len(batch) == len(pending):
            checkpoint("stocks", records)
        report("Stock data", min(start + 100, len(pending)), len(pending))
    if changed:
        raise RuntimeError(f"Universe changed during collection for {len(changed)} listings; restart discovery.")


def probe_fields(symbols=("NASDAQ:AAPL", "NYSE:JPM", "NASDAQ:NVDA", "NYSE:IBM")):
    if isinstance(symbols, str):
        symbols = [symbols]
    supported = []
    for field in ADVANCED:
        try:
            rows = checked_scan([field], list(symbols))
        except (HTTPError, ScanColumnMismatch) as exc:
            if not rejected(exc):
                raise
        else:
            if any(row.get(field) not in (None, "") for row in rows.values()):
                supported.append(field)
    return supported


def collect_news(symbols, results, checkpoint):
    blocked = None
    for index, workers in enumerate((12, 6, 3)):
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
