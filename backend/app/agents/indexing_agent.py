"""Indexing agent. Incrementally updates the vector index for one stored event. Only the event's
own row changes; a correction marks the event it supersedes (the old row stays, flagged).

Free-text notes pass through the injection scan before embedding. Quarantined text is indexed in
its safe form and the flag is kept, so retrieval can warn about it.

Failures are retried a bounded number of times with capped backoff (with_bounded_retries). After the
last attempt the caller dead-letters the event instead of retrying forever."""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime
from typing import Any

from psycopg.types.json import Jsonb

from app.streaming import rules


def with_bounded_retries(
    fn: Callable[[], None], max_retries: int, sleep: Callable[[float], None], base: float = 0.1, cap: float = 1.0
) -> tuple[bool, int, Exception | None]:
    """Run fn up to max_retries + 1 times. Returns (ok, attempts, last_error)."""
    attempts = 0
    last: Exception | None = None
    for attempt in range(max_retries + 1):
        attempts += 1
        try:
            fn()
            return True, attempts, None
        except Exception as exc:  # noqa: BLE001 - every failure is retried, then dead-lettered
            last = exc
            if attempt < max_retries:
                sleep(min(cap, base * (2 ** attempt)))
    return False, attempts, last


def event_summary(row: dict[str, Any]) -> tuple[str, list[str]]:
    payload = row.get("payload") or {}
    notes, flags = rules.scan_free_text(str(payload.get("notes", "")))
    parts = [
        f"{row['event_type']} {row['vehicle_or_asset_id']} at {row['location_id'] or 'network'} on route {row['route_id']}.",
        f"Status: {payload.get('status', 'unknown')}.",
        str(payload.get("summary", "")).strip(),
        f"Reported {row['event_time'].isoformat()} by {row['source_id']} (sequence {row['source_sequence']}).",
    ]
    if payload.get("supersedes_event_id"):
        parts.append(f"Correction of {payload['supersedes_event_id']}.")
    if notes:
        parts.append(f"Notes: {notes}")
    return " ".join(p for p in parts if p), flags


def index_event(conn, embedder, row: dict[str, Any], embedding_model_id: str) -> None:
    content, flags = event_summary(row)
    vector = embedder.embed_documents([content])[0]
    literal = "[" + ",".join(f"{v:.8f}" for v in vector) + "]"
    route_ids = (row.get("payload") or {}).get("affected_route_ids") or [row["route_id"]]
    conn.execute(
        """INSERT INTO retrieval.event_vectors
           (event_id, entity_id, route_ids, event_time, ingest_time, effect, content, injection_flags,
            embedding, embedding_model, index_version, indexed_at)
           VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s::vector, %s, 1, now())
           ON CONFLICT (event_id) DO UPDATE SET content = EXCLUDED.content, embedding = EXCLUDED.embedding,
             injection_flags = EXCLUDED.injection_flags, indexed_at = now()""",
        (
            row["event_id"], row["entity_id"], sorted({str(r) for r in route_ids}), row["event_time"],
            row["ingest_time"], row["effect"], content, flags, literal, embedding_model_id,
        ),
    )
    if row["event_type"] == rules.CORRECTION_TYPE:
        target = (row.get("payload") or {}).get("supersedes_event_id")
        if target:
            conn.execute(
                "UPDATE retrieval.event_vectors SET superseded = true, superseded_by = %s WHERE event_id = %s",
                (row["event_id"], target),
            )


def indexed_at(conn, event_id: str) -> datetime | None:
    row = conn.execute("SELECT indexed_at FROM retrieval.event_vectors WHERE event_id = %s", (event_id,)).fetchone()
    return row["indexed_at"] if row else None


def jsonb(value: Any) -> Jsonb:
    return Jsonb(value)
