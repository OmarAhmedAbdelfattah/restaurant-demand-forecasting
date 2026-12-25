"""
Public reference APIs, no keys:

- Open-Meteo archive: daily max/min temperature and precipitation per city, one JSON file per city and month
- Nager.Date: Egyptian public holidays, one JSON file per year

A month or year that is fully in the past is fetched once and read from the landing cache afterwards.
Transient errors (5xx, 429, timeouts) are retried with exponential backoff; other 4xx fail at once.
Responses are written with sorted keys, so an unchanged response keeps its checksum and the loader skips it.
"""

import json
import time
import urllib.error
import urllib.request
from datetime import date, timedelta
from pathlib import Path

CITIES = {
    # city: (latitude, longitude)
    "cairo": (30.0444, 31.2357),
    "giza": (30.0131, 31.2089),
    "alexandria": (31.2001, 29.9187),
}
WEATHER_API = "https://archive-api.open-meteo.com/v1/archive"
HOLIDAY_API = "https://date.nager.at/api/v3/PublicHolidays"
RETRIES = 4


def fetch(url: str):
    for attempt in range(RETRIES):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "restaurant-demand-forecasting"})
            with urllib.request.urlopen(req, timeout=60) as resp:
                return json.load(resp)
        except (urllib.error.URLError, TimeoutError) as exc:
            if isinstance(exc, urllib.error.HTTPError) and exc.code < 500 and exc.code != 429:
                raise
            if attempt == RETRIES - 1:
                raise
            time.sleep(2 ** attempt)


def _write(path: Path, doc):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(doc, indent=1, sort_keys=True), encoding="utf-8")
    tmp.replace(path)


def _month_starts(first: date, last: date):
    d = first.replace(day=1)
    while d <= last:
        yield d
        d = (d.replace(day=28) + timedelta(days=4)).replace(day=1)


def download_weather(landing: Path, first: date, last: date, today: date | None = None) -> dict:
    today = today or date.today()
    stats = {"fetched": 0, "cached": 0}
    for city, (lat, lon) in CITIES.items():
        for start in _month_starts(first, last):
            end = (start.replace(day=28) + timedelta(days=4)).replace(day=1) - timedelta(days=1)
            path = landing / "weather" / f"weather_{city}_{start}.json"
            if path.exists() and end < today - timedelta(days=7):
                stats["cached"] += 1
                continue
            doc = fetch(f"{WEATHER_API}?latitude={lat}&longitude={lon}&start_date={start}&end_date={min(end, today)}"
                        "&daily=temperature_2m_max,temperature_2m_min,precipitation_sum&timezone=Africa%2FCairo")
            doc["city"] = city
            _write(path, doc)
            stats["fetched"] += 1
    return stats


def download_holidays(landing: Path, first: date, last: date, today: date | None = None) -> dict:
    today = today or date.today()
    stats = {"fetched": 0, "cached": 0}
    for year in range(first.year, last.year + 1):
        path = landing / "holidays" / f"holidays_eg_{year}-01-01.json"
        if path.exists() and year < today.year:
            stats["cached"] += 1
            continue
        _write(path, {"country": "EG", "year": year, "holidays": fetch(f"{HOLIDAY_API}/{year}/EG")})
        stats["fetched"] += 1
    return stats

