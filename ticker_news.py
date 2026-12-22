"""Read structured headline metadata from TradingView's news feed."""

from datetime import datetime, timezone
from functools import lru_cache
from urllib.parse import urljoin, urlsplit

from requests.exceptions import HTTPError, RequestException
from tradingview_scraper.symbols.news import NewsScraper


BASE = "https://www.tradingview.com/"


@lru_cache(maxsize=1)
def news_client():
    client = NewsScraper(export_result=False)
    client.headers = {"User-Agent": "DailyTradingViewScreener/1.0"}
    return client


def read_ticker(symbol):
    exchange, ticker = symbol.split(":", 1)
    try:
        items = news_client().scrape_headlines(symbol=ticker, exchange=exchange)
    except (HTTPError, ValueError) as exc:
        error = exc if isinstance(exc, HTTPError) else exc.__cause__
        if isinstance(error, HTTPError) and error.response is not None:
            return [{"symbol": symbol, "status": "http_error", "detail": str(error.response.status_code)}]
        return [{"symbol": symbol, "status": "request_error", "detail": str(exc)}]
    except (RequestException, RuntimeError) as exc:
        return [{"symbol": symbol, "status": "request_error", "detail": str(exc.__cause__ or exc)}]

    cards = {}
    for item in items or ():
        if not isinstance(item, dict):
            continue
        title, path = item.get("title"), item.get("storyPath")
        if not isinstance(title, str) or not title.strip() or not isinstance(path, str) or not path.startswith("/news/"):
            continue
        try:
            published = datetime.fromtimestamp(item.get("published"), timezone.utc)
        except (TypeError, ValueError, OverflowError, OSError):
            continue
        url = urljoin(BASE, path)
        publisher_url = item.get("publisherUrl") or item.get("link")
        publisher_url = publisher_url if isinstance(publisher_url, str) and urlsplit(publisher_url).scheme in {"http", "https"} else None
        cards.setdefault(url, {"symbol": symbol, "status": "ok", "title": title.strip(), "url": url,
                               "published_at": published.isoformat(), "publisher": item.get("source"), "source_id": item.get("id"),
                               "publisher_url": publisher_url})
    if cards:
        return list(cards.values())
    if items:
        return [{"symbol": symbol, "status": "request_error", "detail": "No usable headline metadata"}]
    return [{"symbol": symbol, "status": "no_complete_cards"}]
