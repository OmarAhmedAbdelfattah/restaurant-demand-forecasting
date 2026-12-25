"""
Entry point for the whole pipeline, used locally and by the Airflow DAGs.

    python -m pipeline unpack
    python -m pipeline bootstrap --through 2026-06-20
    python -m pipeline daily
    python -m pipeline reset
"""

import argparse
import os
import shutil
import subprocess
import sys
from datetime import date, datetime
from pathlib import Path

from ingestion import apis
from ingestion.common import warehouse_connection
from ingestion.load_files import load_all
from pipeline import replay_upstream as upstream

ROOT = Path(__file__).resolve().parents[1]
UPSTREAM = Path(os.getenv("UPSTREAM_DIR", ROOT / "data" / "upstream"))
ARCHIVE = ROOT / "data" / "upstream.tar.xz"
LANDING = Path(os.getenv("LANDING_DIR", ROOT / "data" / "landing"))
DBT_DIR = ROOT / "dbt"


def run_id(prefix):
    return os.getenv("RUN_ID", f"{prefix}__{datetime.now():%Y%m%dT%H%M%S}")


def dbt(*args, rid):
    env = {**os.environ, "PIPELINE_RUN_ID": rid}
    cmd = ["dbt", *args, "--project-dir", str(DBT_DIR), "--profiles-dir", str(DBT_DIR)]
    print("$", " ".join(cmd), flush=True)
    if subprocess.run(cmd, env=env).returncode != 0:
        raise SystemExit(1)


def ingest(rid, through):
    first = upstream.upstream_dates(UPSTREAM)[0]
    # a week past the business date: the forecast needs the calendar for the days it predicts
    horizon = min(through.toordinal() + 7, upstream.upstream_dates(UPSTREAM)[1].toordinal() + 7)
    last = date.fromordinal(horizon)
    print("weather:", apis.download_weather(LANDING, first, last), "holidays:", apis.download_holidays(LANDING, first, last))
    totals, failures = load_all(LANDING, rid)
    for source, t in totals.items():
        print(f"  {source}: {t}")
    if failures:
        raise SystemExit(f"{failures} file(s) failed to load")


def build(rid, full_refresh=False):
    refresh = ["--full-refresh"] if full_refresh else []
    dbt("build", *refresh, "--exclude", "resource_type:seed", "path:models/forecast", "path:models/observability",
        rid=rid)
    env = {**os.environ, "PIPELINE_RUN_ID": rid}
    subprocess.run([sys.executable, "-m", "forecasting.train"], check=True, cwd=ROOT, env=env)
    dbt("build", "--select", "path:models/forecast", "path:models/observability", rid=rid)


def unpack(args=None):
    """Extracts the POS exports and reference files (data/upstream.tar.xz) if they are not there yet."""
    import tarfile

    if (UPSTREAM / "pos").exists():
        print(f"upstream files already in {UPSTREAM}")
        return
    UPSTREAM.parent.mkdir(parents=True, exist_ok=True)
    with tarfile.open(ARCHIVE, "r:xz") as tar:
        tar.extractall(UPSTREAM.parent, filter="data")
    print(f"extracted {ARCHIVE.name} into {UPSTREAM.parent}")


def bootstrap(args):
    rid = run_id("bootstrap")
    unpack()
    print(f"released {upstream.release_files(UPSTREAM, LANDING, args.through)} files through {args.through}")
    ingest(rid, args.through)
    if not args.skip_dbt:
        dbt("seed", rid=rid)
        build(rid, full_refresh=True)


def daily(args):
    rid = run_id("daily")
    day = upstream.next_day(LANDING)
    if day is None:
        raise SystemExit("run the bootstrap first")
    if day > upstream.upstream_dates(UPSTREAM)[1]:
        print("no upstream data left; nothing to do")
        return
    upstream.release_files(UPSTREAM, LANDING, day)
    print(f"released {day}")
    ingest(rid, day)
    if not args.skip_dbt:
        build(rid)


def reset(args):
    if LANDING.exists():
        for child in LANDING.iterdir():
            shutil.rmtree(child) if child.is_dir() else child.unlink()
    conn = warehouse_connection()
    conn.autocommit = True
    with conn.cursor() as cur:
        # the warehouse user can own the system schemas too when it is the database superuser
        cur.execute(
            "select schema_name from information_schema.schemata where schema_owner = current_user "
            "and left(schema_name, 3) <> 'pg_' and schema_name not in ('public', 'information_schema')"
        )
        for (schema,) in cur.fetchall():
            cur.execute(f'drop schema "{schema}" cascade')
    conn.close()
    print("landing files and warehouse schemas removed")


def main():
    parser = argparse.ArgumentParser(prog="python -m pipeline")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("unpack", help="extract the POS exports and reference files").set_defaults(func=unpack)
    b = sub.add_parser("bootstrap", help="release history up to a date, load it, build and forecast")
    b.add_argument("--through", type=date.fromisoformat, required=True)
    b.add_argument("--skip-dbt", action="store_true")
    b.set_defaults(func=bootstrap)
    d = sub.add_parser("daily", help="release the next day, load it, build and forecast")
    d.add_argument("--skip-dbt", action="store_true")
    d.set_defaults(func=daily)
    sub.add_parser("reset", help="drop everything the pipeline created").set_defaults(func=reset)
    args = parser.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
