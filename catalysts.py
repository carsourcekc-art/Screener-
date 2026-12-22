"""Conservative classification of structured TradingView headlines."""
from collections import Counter
from datetime import datetime, timedelta
import re

from headlines import GENERIC, priority, same_story

RULES = [
    ("regulatory", r"\b(fda|ema|regulatory|antitrust)\b", r"\b(approves?|approval|clears?|clearance)\b", r"\b(rejects?|rejection|complete response letter|denies|denial)\b"),
    ("clinical", r"\b(trial|phase [123]|endpoints?)\b", r"\b(met|meets|achieved|achieves) (its |the |all )?primary endpoints?\b", r"\b(misses?|missed|did not meet|fails? to meet|failed to meet) (its |the )?primary endpoints?\b"),
    ("financing", r"\b(financing|offering|placement|bankruptcy|chapter 11|dilution)\b", r"\b(eliminates debt|pays off debt)\b", r"\b(dilutive|bankruptcy|chapter 11)\b"),
    ("merger", r"\b(acquisition|merger|acquires?|buyout|takeover)\b", r"\b(above market|at a premium)\b", r"\b(terminates|terminated|blocks|blocked)\b"),
    ("contract", r"\b(contract|partnership|agreement)\b", r"\b(wins|awarded|secures)\b.{0,55}\b(million|billion)\b", r"\b(cancels|terminates|loses|terminated)\b"),
    ("earnings", r"\b(earnings|guidance|quarterly results|outlook)\b", r"\b(raises|lifts|boosts)\b.{0,40}\b(guidance|outlook)\b", r"\b(cuts|lowers|withdraws)\b.{0,40}\b(guidance|outlook)\b"),
    ("analyst", r"\b(upgrades?|downgrades?)\b", r"\b(upgrades?)\b", r"\b(downgrades?)\b"),
    ("business", r"\b(recall|commercial launch|delist(?:ing)?|shutdown|restructuring)\b", r"\b(commercial launch)\b", r"\b(recall|delist(?:ing)?|shutdown)\b"),
]


def classify(title):
    if GENERIC.search(title):
        return "general", "ordinary", "neutral"
    for category, signal, positive, negative in RULES:
        if re.search(signal, title, re.I):
            up = bool(re.search(positive, title, re.I))
            down = bool(re.search(negative, title, re.I))
            direction = ("positive" if up else "negative") if up != down else "uncertain"
            return category, "major" if up or down else "candidate", direction
    return "general", "ordinary", "neutral"


def archive_news(existing, incoming):
    kept = list(existing)
    by_symbol = {}
    for story in kept:
        by_symbol.setdefault(story["symbol"], []).append(story)
    daily = Counter((s["symbol"], s["day"]) for s in kept if s["significance"] != "major")
    rank = {"major": 3, "candidate": 2, "ordinary": 1}
    for story in sorted(incoming, key=lambda s: (rank[s["significance"]], priority(s["title"]), s["published"]), reverse=True):
        similar = by_symbol.setdefault(story["symbol"], [])
        numbers = re.findall(r"\b\d+(?:[.,]\d+)*%?", story["title"])
        if any(old["source_id"] == story["source_id"] or
               (old["day"] == story["day"] and
                re.findall(r"\b\d+(?:[.,]\d+)*%?", old["title"]) == numbers and
                same_story(old, story)) for old in similar):
            continue
        key = (story["symbol"], story["day"])
        if story["significance"] != "major" and daily[key] >= 20:
            continue
        if story["significance"] != "major":
            daily[key] += 1
        similar.append(story)
        kept.append(story)
    return kept


def counts(archive, as_of):
    totals = {}
    for item in archive:
        direction = item["direction"]
        if item["significance"] != "major" or direction not in {"positive", "negative"}:
            continue
        published = datetime.fromisoformat(item["published"])
        captured = datetime.fromisoformat(item["first_seen"])
        if published > as_of or captured > as_of:
            continue
        stock = totals.setdefault(item["symbol"], Counter())
        for days in (7, 30, 60, 90):
            if as_of - timedelta(days=days) < published:
                stock[f"catalyst_{direction}_{days}d"] += 1
    return totals


def event_returns(archive, as_of, close_history, session_closes):
    """Use regular closes with an unbroken, comparable previous close chain."""
    from bisect import bisect_left
    from decimal import Decimal, InvalidOperation

    choices = {}
    cutoff = as_of - timedelta(days=90)
    for story in archive:
        if story["significance"] != "major":
            continue
        published = datetime.fromisoformat(story["published"])
        captured = datetime.fromisoformat(story["first_seen"])
        if cutoff <= published <= as_of and captured <= as_of:
            if story["symbol"] not in choices or published > choices[story["symbol"]]:
                choices[story["symbol"]] = published

    ends = [end for _, end in session_closes]
    returns = {}
    for symbol, event in choices.items():
        start = bisect_left(ends, event)
        if start == len(ends):
            continue
        first = last = None
        try:
            for day, _ in session_closes[start:]:
                current, previous = close_history[day][symbol]
                close = Decimal(current)
                if close <= 0:
                    break
                if last is not None and abs(Decimal(previous) / last - 1) > Decimal("0.001"):
                    break
                first = first if first is not None else close
                last = close
            else:
                if first is not None:
                    returns[symbol] = 100 * (last / first - 1)
        except (KeyError, TypeError, InvalidOperation):
            continue
    return returns
