"""Event contract validation (PRD section 6, reason codes) and the producer gate (PRD section 10)."""

import time
from datetime import timedelta

import pytest

from app.agents.producer_auth_agent import authorize_publish, verify_producer_token
from app.agents.schema_validation_agent import validate_raw
from app.models import TransitEvent
from app.security.tokens import TokenError, issue_token, verify_token
from tests.unit.harness import NOW, raw_event

KEY = "unit-test-key-0123456789abcdef0123"


def good(**overrides):
    raw = raw_event("evt-ok-1", "incident.notice", "ops-control-center", 1, NOW - timedelta(minutes=5),
                    payload={"status": "closed"})
    raw.update(overrides)
    return raw


def test_valid_event_passes_and_keeps_contract_fields():
    event, reason, _ = validate_raw(good(), NOW)
    assert reason is None
    assert isinstance(event, TransitEvent)
    assert event.schema_version == "1.0" and event.source_sequence == 1


@pytest.mark.parametrize("raw,reason", [
    ("not-an-object", "SCHEMA_INVALID"),
    (good(event_type="train.teleport"), "UNKNOWN_EVENT_TYPE"),
    (good(schema_version="2.0"), "UNSUPPORTED_SCHEMA_VERSION"),
    (good(event_time="2026-12-26T08:00:00"), "INVALID_TIMESTAMP"),
    (good(event_time=(NOW + timedelta(days=3)).isoformat()), "FUTURE_TIMESTAMP"),
    (good(event_id="bad id with spaces"), "SCHEMA_INVALID"),
    (good(source_sequence=-1), "SCHEMA_INVALID"),
    (good(unexpected_field=1), "SCHEMA_INVALID"),
    ({k: v for k, v in good().items() if k != "route_id"}, "SCHEMA_INVALID"),
])
def test_invalid_events_get_a_traceable_reason_code(raw, reason):
    event, got, detail = validate_raw(raw, NOW)
    assert event is None
    assert got == reason
    assert detail


def test_gate_allows_the_right_producer_for_its_own_type(principals):
    assert authorize_publish(principals["ops-control-center"], good()) == ("allow", "OK")


def test_gate_denies_spoofed_source_id(principals):
    # vehicle-gateway tries to publish as the operations control centre
    decision, reason = authorize_publish(principals["vehicle-gateway"], good())
    assert (decision, reason) == ("deny", "SOURCE_MISMATCH")


def test_gate_denies_unauthorized_producer_for_trusted_type(principals):
    raw = good(source_id="rogue-feed")
    assert authorize_publish(principals["rogue-feed"], raw) == ("deny", "NOT_AUTHORIZED_EVENT_TYPE")


def test_gate_denies_unknown_and_revoked_and_operator_principals(principals):
    assert authorize_publish(None, good()) == ("deny", "PRINCIPAL_UNKNOWN")
    revoked = {**principals["ops-control-center"], "status": "revoked"}
    assert authorize_publish(revoked, good()) == ("deny", "PRINCIPAL_REVOKED")
    operator = {**principals["ops-control-center"], "kind": "operator"}
    assert authorize_publish(operator, good()) == ("deny", "NOT_A_PRODUCER")


def test_token_round_trip_and_tamper_detection():
    token = issue_token({"sub": "vehicle-gateway", "kind": "producer"}, KEY, 60)
    assert verify_token(token, KEY)["sub"] == "vehicle-gateway"
    payload, sig = token.split(".")
    forged = payload[:-2] + ("AA" if payload[-2:] != "AA" else "BB") + "." + sig
    with pytest.raises(TokenError):
        verify_token(forged, KEY)


def test_token_expires_and_wrong_key_is_rejected():
    token = issue_token({"sub": "x", "kind": "producer"}, KEY, 60, now=time.time() - 3600)
    with pytest.raises(TokenError, match="expired"):
        verify_token(token, KEY)
    with pytest.raises(TokenError, match="bad signature"):
        verify_producer_token(issue_token({"sub": "x", "kind": "producer"}, KEY, 60), "another-key-entirely-0123456789")
