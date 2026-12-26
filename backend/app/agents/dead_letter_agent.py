"""Dead-letter agent. Stores an invalid or rejected log entry with its reason code. Nothing is deleted:
operators can replay a corrected event by publishing a new event_id."""

from __future__ import annotations

from app.streaming import store


def dead_letter(conn, log_row: dict, reason: str, detail: str, event_id: str | None) -> dict:
    store.insert_dead_letter(conn, log_row, reason, detail, event_id)
    return {"outcome": "dead_lettered", "reason_code": reason, "detail": detail}
