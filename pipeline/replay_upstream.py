"""
Stands in for the POS: releases the daily order export files up to a day. Weather and holidays come from the
public APIs in the ingest step.
"""

import re
import shutil
from datetime import date, timedelta
from pathlib import Path

FILE_DATE = re.compile(r"(\d{4}-\d{2}-\d{2})\.\w+$")


def file_date(path: Path):
    m = FILE_DATE.search(path.name)
    return date.fromisoformat(m.group(1)) if m else None


def upstream_dates(upstream: Path):
    dates = [file_date(p) for p in (upstream / "pos").glob("pos_orders_*.jsonl")]
    return min(dates), max(dates)


def released_through(landing: Path):
    dates = [file_date(p) for p in (landing / "pos").glob("pos_orders_*.jsonl")]
    return max(dates) if dates else None


def next_day(landing: Path):
    current = released_through(landing)
    return None if current is None else current + timedelta(days=1)


def release_files(upstream: Path, landing: Path, through: date) -> int:
    (landing / "pos").mkdir(parents=True, exist_ok=True)
    copied = 0
    for path in sorted((upstream / "pos").glob("pos_orders_*.jsonl")):
        target = landing / "pos" / path.name
        if file_date(path) <= through and not target.exists():
            shutil.copy2(path, target)
            copied += 1
    return copied


