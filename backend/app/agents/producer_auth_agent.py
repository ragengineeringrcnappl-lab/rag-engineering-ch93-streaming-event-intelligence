"""Producer gate agent. Verifies the producer bearer token, the principal's status, that the event's
source_id is the caller (no spoofing), and that the caller may publish the event type.

Trusted operational types (incident.notice, incident.correction, service.bulletin) are only
allowed for principals whose allowed_event_types list names them. The processor re-checks the
same rule later, so a row written straight into the log cannot bypass the gate."""

from __future__ import annotations

from typing import Any

from app.models import TRUSTED_EVENT_TYPES
from app.security.tokens import TokenError, verify_token


def verify_producer_token(token: str, signing_key: str) -> dict[str, Any]:
    claims = verify_token(token, signing_key)
    if claims.get("kind") != "producer" and claims.get("kind") != "operator":
        raise TokenError("unknown principal kind")
    return claims


def authorize_publish(principal: dict[str, Any] | None, body: dict[str, Any]) -> tuple[str, str]:
    """Return (decision, reason_code). decision is 'allow' or 'deny'."""
    if principal is None:
        return "deny", "PRINCIPAL_UNKNOWN"
    if principal["status"] != "active":
        return "deny", "PRINCIPAL_REVOKED"
    if principal["kind"] != "producer":
        return "deny", "NOT_A_PRODUCER"
    if body.get("source_id") != principal["principal_id"]:
        return "deny", "SOURCE_MISMATCH"
    if not authorize_event_type(principal, body.get("event_type")):
        return "deny", "NOT_AUTHORIZED_EVENT_TYPE"
    return "allow", "OK"


def authorize_event_type(principal: dict[str, Any] | None, event_type: str | None) -> bool:
    if principal is None or principal["status"] != "active" or principal["kind"] != "producer":
        return False
    return event_type in set(principal["allowed_event_types"] or [])


def is_trusted_type(event_type: str | None) -> bool:
    return event_type in TRUSTED_EVENT_TYPES
