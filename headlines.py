"""Weekly news ranking with one priority story per available day."""
from datetime import datetime
import re

CATALYST = re.compile(
    r"\b(?:fda|pdufa|complete response letter|phase [123]|clinical trial|"
    r"primary endpoint|topline results|stock offering|registered direct|"
    r"public offering|private placement|earnings|quarterly results|"
    r"merger|acquire[sd]?|acquisition|contract award|awarded a contract|"
    r"regulatory approval|bankruptcy|chapter 11)\b", re.I
)
GENERIC = re.compile(
    r"\b(?:stocks to (?:buy|watch)|should you (?:buy|sell)|is it time to|"
    r"market recap|week in review|top \d+ stocks|what you need to know|"
    r"what to know|market movers|what investors should know|could this be)\b", re.I
)
WORDS = re.compile(r"[a-z0-9]+")


def priority(title):
    if GENERIC.search(title):
        return 0
    return 2 if CATALYST.search(title) else 1


def rank(article):
    return priority(article["title"]), datetime.fromisoformat(article["published"]), article["url"]


def same_story(first, second):
    a = WORDS.findall(first["title"].casefold())
    b = WORDS.findall(second["title"].casefold())
    if a == b:
        return True
    if first["day"] != second["day"]:
        return False
    a, b = set(a), set(b)
    return min(len(a), len(b)) >= 6 and len(a & b) / len(a | b) >= 0.83


def weekly_selection(articles, limit=5):
    """Prioritize day coverage and allow distinct catalysts to replace generic roundups."""
    by_url = {}
    for story in sorted(articles, key=lambda row: row["first_seen"]):
        by_url.setdefault(story["url"].rstrip("/"), story)
    ranked = []
    for story in sorted(by_url.values(), key=rank, reverse=True):
        if not any(same_story(story, kept) for kept in ranked):
            ranked.append(story)
    daily = {}
    for story in ranked:
        daily.setdefault(story["day"], story)
    chosen = list(daily.values())[:limit]
    for story in ranked:
        if story in chosen:
            continue
        if len(chosen) < limit:
            chosen.append(story)
        elif priority(story["title"]) == 2:
            weakest = min(chosen, key=rank)
            if priority(weakest["title"]) == 0:
                chosen.remove(weakest)
                chosen.append(story)
    return sorted(chosen, key=lambda row: datetime.fromisoformat(row["published"]), reverse=True)
