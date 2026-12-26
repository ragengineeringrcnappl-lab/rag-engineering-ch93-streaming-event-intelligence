"""Database access for the stream. Functions take an open connection so callers control transactions."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime
from typing import Any

from psycopg.types.json import Jsonb


def raw_hash(raw: dict) -> str:
    return hashlib.sha256(json.dumps(raw, sort_keys=True, separators=(",", ":"), default=str).encode()).hexdigest()


def append_log(conn, producer_id: str, raw: dict) -> dict[str, Any]:
    row = conn.execute(
        "INSERT INTO stream.event_log (producer_id, raw, raw_sha256) VALUES (%s, %s, %s) "
        "RETURNING log_offset, received_at",
        (producer_id, Jsonb(raw), raw_hash(raw)),
    ).fetchone()
    return row


def log_head(conn) -> int:
    return conn.execute("SELECT COALESCE(MAX(log_offset), 0) AS head FROM stream.event_log").fetchone()["head"]


def get_checkpoint(conn, consumer: str, for_update: bool = False) -> dict[str, Any]:
    sql = "SELECT * FROM stream.consumer_checkpoints WHERE consumer = %s"
    if for_update:
        sql += " FOR UPDATE"
    return conn.execute(sql, (consumer,)).fetchone()


def set_checkpoint(conn, consumer: str, last_offset: int, max_event_time: datetime | None) -> None:
    conn.execute(
        "UPDATE stream.consumer_checkpoints SET last_offset = %s, max_event_time = %s, updated_at = now() "
        "WHERE consumer = %s",
        (last_offset, max_event_time, consumer),
    )


def get_config(conn) -> dict[str, Any]:
    rows = conn.execute("SELECT key, value FROM control.stream_config").fetchall()
    return {r["key"]: r["value"] for r in rows}


def load_principal(conn, principal_id: str) -> dict[str, Any] | None:
    return conn.execute("SELECT * FROM control.principals WHERE principal_id = %s", (principal_id,)).fetchone()


def record_outcome(conn, log_offset: int, event_id: str | None, outcome: str, effect: str | None, reason: str | None) -> None:
    conn.execute(
        "INSERT INTO stream.processing_outcomes (log_offset, event_id, outcome, effect, reason_code) "
        "VALUES (%s, %s, %s, %s, %s) ON CONFLICT (log_offset) DO NOTHING",
        (log_offset, event_id, outcome, effect, reason),
    )


def insert_dead_letter(conn, log_row: dict, reason: str, detail: str, event_id: str | None) -> None:
    conn.execute(
        "INSERT INTO stream.dead_letters (log_offset, producer_id, event_id, reason_code, detail, raw) "
        "VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT (log_offset) DO NOTHING",
        (log_row["log_offset"], log_row["producer_id"], event_id, reason, detail, Jsonb(log_row["raw"])),
    )
    record_outcome(conn, log_row["log_offset"], event_id, "dead_lettered", None, reason)
