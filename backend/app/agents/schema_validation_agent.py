"""Schema validation agent. Validates a raw log entry against the TransitEvent contract (schema 1.0)
and returns a reason code for every rejection, so the dead-letter queue is traceable."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

from pydantic import ValidationError

from app.models import ALL_EVENT_TYPES, SCHEMA_VERSION, TransitEvent

REASON_CODES = (
    "SCHEMA_INVALID",
    "UNKNOWN_EVENT_TYPE",
    "UNSUPPORTED_SCHEMA_VERSION",
    "INVALID_TIMESTAMP",
    "FUTURE_TIMESTAMP",
    "NOT_AUTHORIZED_EVENT_TYPE",
    "PRINCIPAL_REVOKED",
    "CONFLICTING_DUPLICATE",
    "SEQUENCE_REUSED",
    "INDEX_UPDATE_FAILED",
)


def validate_raw(
    raw: Any, now: datetime, max_future: timedelta = timedelta(hours=24)
) -> tuple[TransitEvent | None, str | None, str]:
    """Return (event, None, 'ok') when valid, else (None, reason_code, human detail)."""
    if not isinstance(raw, dict):
        return None, "SCHEMA_INVALID", "event must be a JSON object"
    event_type = raw.get("event_type")
    if event_type not in ALL_EVENT_TYPES:
        return None, "UNKNOWN_EVENT_TYPE", f"event_type {event_type!r} is not in the registry"
    if raw.get("schema_version") != SCHEMA_VERSION:
        return None, "UNSUPPORTED_SCHEMA_VERSION", f"schema_version {raw.get('schema_version')!r} is not {SCHEMA_VERSION}"
    try:
        event = TransitEvent.model_validate(raw)
    except ValidationError as exc:
        err = exc.errors()[0]
        field = ".".join(str(p) for p in err["loc"]) or "event"
        if field == "event_time" and "timezone" not in str(err["msg"]).lower():
            return None, "INVALID_TIMESTAMP", f"event_time: {err['msg']}"
        return None, "SCHEMA_INVALID", f"{field}: {err['msg']}"
    if event.event_time.tzinfo is None:
        return None, "INVALID_TIMESTAMP", "event_time must include a timezone offset"
    if event.event_time > now.astimezone(timezone.utc) + max_future:
        return None, "FUTURE_TIMESTAMP", "event_time is more than 24 hours in the future"
    return event, None, "ok"
