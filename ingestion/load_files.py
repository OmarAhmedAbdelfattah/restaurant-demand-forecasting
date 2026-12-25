"""
Loads landing files into the raw schema.

- POS orders: one JSON document per line, stored whole in jsonb and parsed in dbt
- weather and holiday API responses: one JSON document per file
- a file is loaded once; if its checksum changes it is reloaded (delete + copy in one transaction)
- new JSON key paths are recorded in raw.schema_registry instead of failing the load
- every attempt is written to raw.ingestion_log
"""

import argparse
import csv
import hashlib
import io
import json
import os
import re
import sys
from datetime import date
from pathlib import Path

from psycopg2 import sql

from ingestion.common import LoadLog, copy_rows, default_run_id, ensure_metadata_tables, last_success_checksum, \
    register_fields, warehouse_connection

SOURCES = {
    # name: (folder, raw table, file prefix, format)
    "pos_orders": ("pos", "pos_orders", "pos_orders", "jsonl"),
    "weather": ("weather", "weather_daily", "weather", "json"),
    "holidays": ("holidays", "public_holidays", "holidays_eg", "json"),
}
FILE_DATE = re.compile(r"(\d{4}-\d{2}-\d{2})\.\w+$")


def checksum(path: Path) -> str:
    h = hashlib.md5()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def key_paths(node, prefix=""):
    # lists of objects are registered once as path[]; lists of scalars (the weather series) are leaves
    if isinstance(node, dict):
        for k, v in node.items():
            yield from key_paths(v, f"{prefix}.{k}" if prefix else k)
    elif isinstance(node, list) and node and isinstance(node[0], (dict, list)):
        for v in node:
            yield from key_paths(v, prefix + "[]")
    else:
        yield prefix


def load_file(conn, path: Path, source: str, run_id: str, force=False):
    _, table, _, fmt = SOURCES[source]
    m = FILE_DATE.search(path.name)
    file_date = date.fromisoformat(m.group(1)) if m else None
    digest = checksum(path)
    log = LoadLog(run_id, source, fmt, f"raw.{table}", path.name, file_date, digest)

    with conn.cursor() as cur:
        ensure_metadata_tables(cur)
        conn.commit()
        if not force and last_success_checksum(cur, path.name) == digest:
            return "skipped", 0

    meta = [path.name, file_date.isoformat() if file_date else "", log.started_at.isoformat(), log.load_id]
    buffer = io.StringIO()
    writer = csv.writer(buffer)
    try:
        if fmt == "jsonl":
            docs = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
        else:
            docs = [json.loads(path.read_text(encoding="utf-8"))]
        fields = set()
        for doc in docs:
            fields.update(key_paths(doc))
            writer.writerow([json.dumps(doc)] + meta)
        with conn.cursor() as cur:
            cur.execute(
                sql.SQL("create table if not exists raw.{} (payload jsonb, "
                        "_source_file text, _file_date text, _loaded_at text, _load_id text)")
                .format(sql.Identifier(table))
            )
            added = register_fields(cur, source, fields, path.name)
            cur.execute(sql.SQL("delete from raw.{} where _source_file = %s").format(sql.Identifier(table)), (path.name,))
            buffer.seek(0)
            copy_rows(cur, conn, table, ["payload"], buffer)
            log.write(cur, "success", rows=len(docs), columns_added=added)
        conn.commit()
        return "loaded", len(docs)
    except Exception as exc:
        conn.rollback()
        with conn.cursor() as cur:
            log.write(cur, "failed", error=str(exc))
        conn.commit()
        raise


def load_all(landing: Path, run_id: str, sources=None, force=False):
    conn = warehouse_connection()
    totals, failures = {}, 0
    for source in sources or SOURCES:
        folder, _, prefix, fmt = SOURCES[source]
        for path in sorted((landing / folder).glob(f"{prefix}_*.{fmt}")):
            try:
                status, rows = load_file(conn, path, source, run_id, force)
            except Exception as exc:
                print(f"FAILED {path.name}: {exc}", file=sys.stderr)
                failures += 1
                continue
            t = totals.setdefault(source, {"loaded": 0, "skipped": 0, "rows": 0})
            t[status] += 1
            t["rows"] += rows
    conn.close()
    return totals, failures


def main():
    parser = argparse.ArgumentParser(description="Load landing files into the raw schema")
    parser.add_argument("--landing", type=Path, default=Path(os.getenv("LANDING_DIR", "data/landing")))
    parser.add_argument("--source", choices=list(SOURCES), action="append")
    parser.add_argument("--run-id", default=default_run_id())
    parser.add_argument("--force", action="store_true", help="reload files even if unchanged")
    args = parser.parse_args()
    totals, failures = load_all(args.landing, args.run_id, args.source, args.force)
    for source, t in totals.items():
        print(source, t)
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
