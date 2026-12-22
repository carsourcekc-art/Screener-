"""TradingView discovery and the agreed exclusions."""
import json
import re
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

URL = "https://scanner.tradingview.com/america/scan"
INDUSTRY_GROUPS = {
    "Regulated electric utilities": ("Electric Utilities", "Utilities - Regulated Electric"),
    "Regulated gas utilities": ("Gas Distributors", "Utilities - Regulated Gas"),
    "Water utilities": ("Water Utilities", "Utilities - Regulated Water"),
    "Packaged foods": ("Food: Major Diversified", "Food: Specialty/Candy", "Packaged Foods"),
    "Household and personal products": ("Household/Personal Care", "Household & Personal Products"),
    "Beverages": ("Beverages: Alcoholic", "Beverages: Non-Alcoholic", "Beverages"),
    "Grocery stores": ("Food Retail", "Grocery Stores"),
    "Insurance": ("Multi-Line Insurance", "Specialty Insurance", "Insurance Brokers/Services", "Insurance"),
    "Regional banks": ("Regional Banks", "Banks - Regional"),
    "Diversified banks": ("Major Banks", "Banks - Diversified"),
    "REITs": ("Real Estate Investment Trusts", "REIT"),
    "Asset management": ("Investment Managers", "Asset Management"),
    "Shell companies and SPACs": ("Shell Companies", "Blank Check Companies", "SPACs"),
    "Traditional telecom": ("Major Telecommunications", "Wireless Telecommunications", "Telecom Services"),
    "Oil and gas midstream": ("Oil & Gas Pipelines", "Oil & Gas Midstream"),
    "Integrated oil and gas": ("Integrated Oil", "Oil & Gas Integrated"),
    "Waste management": ("Environmental Services", "Waste Management"),
    "Railroads": ("Railroads",),
    "Healthcare plans": ("Managed Health Care", "Healthcare Plans"),
    "Medical distribution": ("Medical Distributors", "Medical Distribution"),
    "Tobacco": ("Tobacco",),
    "Property and casualty insurance": ("Property/Casualty Insurance", "Insurance - Property & Casualty"),
    "Life insurance": ("Life/Health Insurance", "Insurance - Life"),
    "Food distribution": ("Food Distributors", "Food Distribution"),
    "Department stores": ("Department Stores",),
    "Packaging and containers": ("Containers/Packaging", "Packaging & Containers"),
    "Electric equipment and parts": ("Electrical Products", "Electrical Equipment & Parts"),
}
EXCLUDED_INDUSTRIES = {industry.casefold(): reason for reason, aliases in INDUSTRY_GROUPS.items()
                       for industry in aliases}
NON_COMMON = {"preferred", "preference", "warrant", "right", "rights", "unit",
              "fund", "etf", "etn", "cef", "closedend", "adr", "dr", "spac", "shell"}
DISCOVERY_COLUMNS = ["description", "industry", "type", "typespecs", "country", "is_primary"]
EXCHANGES = {"NASDAQ", "NYSE", "AMEX", "NYSEARCA", "CBOE", "BATS", "OTC"}
SHELL_NAME = re.compile(r"\b(?:blank check|special purpose acquisition|"
                        r"acquisition (?:corp(?:oration)?|co(?:mpany)?|ltd|limited|plc)|spac)\b", re.I)


def exclusion(symbol, row):
    if symbol.split(":", 1)[0] not in EXCHANGES or row["country"] not in {"United States", "US"}:
        return "Outside U.S. universe"
    if row["is_primary"] is not True:
        return "Secondary listing"
    specs = {str(value).casefold() for value in (row["typespecs"] or ())}
    if row["type"] != "stock" or specs & NON_COMMON or "common" not in specs:
        return "Excluded security type"
    if SHELL_NAME.search(row["description"] or ""):
        return "Shell companies and SPACs"
    return EXCLUDED_INDUSTRIES.get((row["industry"] or "").casefold())


class ScanColumnMismatch(ValueError):
    """The response cannot safely be mapped to the requested fields."""


def request_scan(columns, *, symbols=None, filters=None, offset=0, count=100):
    payload = {
        "columns": columns,
        "range": [offset, offset + count],
        "sort": {"sortBy": "name", "sortOrder": "asc"},
        "symbols": {"tickers": symbols or [], "query": {"types": []}},
    }
    if filters:
        payload["filter"] = filters
    request = Request(URL, json.dumps(payload).encode(), {"Content-Type": "application/json"})
    for attempt in range(3):
        try:
            with urlopen(request, timeout=20) as response:
                data = json.load(response)
            break
        except HTTPError as exc:
            if exc.code not in {408, 500, 502, 503, 504} or attempt == 2:
                raise
        except (URLError, TimeoutError, json.JSONDecodeError):
            if attempt == 2:
                raise
        time.sleep(2 ** attempt)
    result = {}
    for entry in data["data"]:
        symbol = entry["s"]
        if symbol in result or (symbols is not None and symbol not in symbols):
            raise ValueError("TradingView returned an unexpected stock symbol.")
        if len(columns) != len(entry["d"]):
            raise ScanColumnMismatch("TradingView returned a different number of fields than requested.")
        result[symbol] = dict(zip(columns, entry["d"], strict=True))
    return int(data["totalCount"]), result


def discover(report, limit=None):
    filters = [
        {"left": "country", "operation": "equal", "right": "United States"},
        {"left": "type", "operation": "equal", "right": "stock"},
        {"left": "is_primary", "operation": "equal", "right": True},
    ]
    symbols, seen, excluded = [], set(), {}
    while True:
        total, rows = request_scan(DISCOVERY_COLUMNS, filters=filters, offset=len(seen), count=100)
        if not rows:
            if len(seen) < total:
                raise RuntimeError(f"TradingView discovery stopped at {len(seen)} of {total} listings.")
            break
        if seen.intersection(rows):
            raise RuntimeError("TradingView repeated a discovery page. Weekly output was left intact.")
        for symbol, row in rows.items():
            reason = exclusion(symbol, row)
            if reason:
                excluded[reason] = excluded.get(reason, 0) + 1
            else:
                symbols.append(symbol)
        seen.update(rows)
        report("Discovering stocks", len(seen), total)
        if len(seen) >= total or (limit and len(symbols) >= limit):
            break
    return symbols[:limit], len(seen), excluded
