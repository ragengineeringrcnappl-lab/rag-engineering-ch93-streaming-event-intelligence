"""Runs schema.sql and seeds demo principals once per deployment. Compose runs this as the one-shot `migrate` service.

Usage: python -m app.db.migrate
"""

from __future__ import annotations

import hashlib
import json
import os
import sys
import time
from pathlib import Path

import psycopg

SCHEMA_PATH = Path(__file__).with_name("schema.sql")


def seed_principals(conn, principals_path: str) -> int:
    rows = json.loads(Path(principals_path).read_text(encoding="utf-8"))["principals"]
    for row in rows:
        conn.execute(
            """INSERT INTO control.principals (principal_id, kind, secret_sha256, allowed_event_types)
               VALUES (%s, %s, %s, %s)
               ON CONFLICT (principal_id) DO UPDATE SET
                 kind = EXCLUDED.kind, secret_sha256 = EXCLUDED.secret_sha256,
                 allowed_event_types = EXCLUDED.allowed_event_types""",
            (row["principal_id"], row["kind"], hashlib.sha256(row["secret"].encode()).hexdigest(), row["allowed_event_types"]),
        )
    return len(rows)


def run(database_url: str, principals_path: str, attempts: int = 30) -> None:
    sql = SCHEMA_PATH.read_text(encoding="utf-8")
    for attempt in range(1, attempts + 1):
        try:
            with psycopg.connect(database_url, autocommit=True) as conn:
                conn.execute(sql)
                count = seed_principals(conn, principals_path)
            print(f"schema applied, {count} principals seeded", flush=True)
            return
        except psycopg.OperationalError as exc:
            print(f"database not ready (attempt {attempt}/{attempts}): {exc}", flush=True)
            time.sleep(2)
    raise SystemExit("could not connect to the database")


if __name__ == "__main__":
    run(
        os.getenv("DATABASE_URL", "postgresql://transit:transit@localhost:5432/transit_events"),
        os.getenv("PRINCIPALS_PATH", "/app/data/fixtures/principals.json"),
    )
    sys.exit(0)
