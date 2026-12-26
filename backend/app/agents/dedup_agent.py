"""Deduplication agent. Two idempotency keys: the stable event_id, and (source_id, source_sequence).

  same event_id, same content hash      -> duplicate (no new rows, no new projection)
  same event_id, different content      -> CONFLICTING_DUPLICATE (dead-lettered, never applied)
  same (source_id, source_sequence) but a different event_id -> SEQUENCE_REUSED (dead-lettered)
"""

from __future__ import annotations

from typing import Any


def check_duplicate(conn, event_id: str, source_id: str, source_sequence: int, content_sha256: str) -> tuple[str, str]:
    """Return (verdict, detail). verdict is one of: new, duplicate, conflict, sequence_reused."""
    same_id = conn.execute(
        "SELECT content_sha256 FROM stream.events WHERE event_id = %s", (event_id,)
    ).fetchone()
    if same_id is not None:
        if same_id["content_sha256"] == content_sha256:
            return "duplicate", "event_id already stored with identical content"
        return "conflict", "event_id already stored with different content"
    same_seq = conn.execute(
        "SELECT event_id FROM stream.events WHERE source_id = %s AND source_sequence = %s",
        (source_id, source_sequence),
    ).fetchone()
    if same_seq is not None:
        return "sequence_reused", f"source sequence {source_sequence} already used by {same_seq['event_id']}"
    return "new", "ok"


def dedup_node_result(verdict: str, detail: str) -> dict[str, Any]:
    if verdict == "duplicate":
        return {"outcome": "duplicate", "reason_code": None, "detail": detail}
    if verdict == "conflict":
        return {"outcome": "dead_lettered", "reason_code": "CONFLICTING_DUPLICATE", "detail": detail}
    if verdict == "sequence_reused":
        return {"outcome": "dead_lettered", "reason_code": "SEQUENCE_REUSED", "detail": detail}
    return {"outcome": "new", "reason_code": None, "detail": detail}
