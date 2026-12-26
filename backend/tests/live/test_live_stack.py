"""Live end-to-end tests against the running compose stack. Skipped unless LIVE_STACK=1.

They run the PRD acceptance tests (section 10) through the real gate, Postgres log, processor and
LangGraph workflow. Every test publishes its own synthetic events (unique tags), so repeated runs are safe."""

import json
import os
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx
import pytest

from app.simulation.scenario import anchor, run_base, scenario

LIVE = os.getenv("LIVE_STACK") == "1"
CONTROL = os.getenv("CONTROL_URL", "http://localhost:8104")
DATA = os.getenv("DATA_URL", "http://localhost:8105")
SECRETS = {p["principal_id"]: p["secret"] for p in json.loads(
    (Path(__file__).resolve().parents[2] / "data" / "fixtures" / "principals.json").read_text())["principals"]}

pytestmark = pytest.mark.skipif(not LIVE, reason="set LIVE_STACK=1 with the compose stack running")


def _token(pid: str) -> str:
    r = httpx.post(f"{CONTROL}/v1/auth/token", json={"principal_id": pid, "secret": SECRETS[pid]}, timeout=10)
    r.raise_for_status()
    return r.json()["access_token"]


def _h(pid: str) -> dict:
    return {"Authorization": f"Bearer {_token(pid)}"}


def _publish(pid: str, event: dict):
    return httpx.post(f"{DATA}/v1/events", headers=_h(pid), json=event, timeout=15)


def _wait(fn, timeout: float = 30.0, every: float = 0.25):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        last = fn()
        if last:
            return last
        time.sleep(every)
    raise AssertionError(f"condition not met within {timeout}s; last value: {last!r}")


def _event_row(event_id: str):
    r = httpx.get(f"{DATA}/v1/events/{event_id}", timeout=10)
    return r.json() if r.status_code == 200 else None


def _projected(event_id: str):
    row = _event_row(event_id)
    return row if row and row.get("status") == "projected" else None


def _indexed(event_id: str):
    row = _event_row(event_id)
    return row if row and row.get("indexed") else None


def _anchor() -> datetime:
    """Event-time anchor: the newest event time already in the stream, or now (see scenario.anchor)."""
    newest = httpx.get(f"{DATA}/v1/status", timeout=10).json().get("watermark_event_time")
    return anchor(datetime.fromisoformat(newest) if newest else None)


def _ask(question: str, **extra):
    body = {"question": question, **extra}
    r = httpx.post(f"{DATA}/v1/ask", json=body, timeout=30)
    r.raise_for_status()
    return r.json()


def _projection(entity_id: str):
    rows = httpx.get(f"{DATA}/v1/live/projections", params={"limit": 500}, timeout=10).json()
    return next((r for r in rows if r["entity_id"] == entity_id), None)


def _outcomes() -> dict:
    return httpx.get(f"{CONTROL}/v1/consumers", timeout=10).json()["outcomes"]


@pytest.fixture(scope="module")
def tag():
    return uuid.uuid4().hex[:8]


@pytest.fixture(scope="module")
def normal_run(tag):
    """Publish the normal scenario once; later tests reuse its events."""
    groups = scenario(_anchor(), tag, base=run_base())
    for ev in groups["normal"]:
        pid = ev["source_id"]
        r = _publish(pid, ev)
        assert r.status_code == 202, r.text
    return groups


# ---------- services, identity and documentation ----------------------------------------------

def test_both_services_are_healthy_and_publish_openapi():
    for base in (CONTROL, DATA):
        assert httpx.get(f"{base}/health", timeout=10).json()["status"] == "ok"
        spec = httpx.get(f"{base}/openapi.json", timeout=10).json()
        assert spec["paths"], base
    assert httpx.get(f"{DATA}/docs", timeout=10).status_code == 200
    assert httpx.get(f"{CONTROL}/docs", timeout=10).status_code == 200


def test_wrong_secret_is_rejected_and_no_token_is_issued():
    r = httpx.post(f"{CONTROL}/v1/auth/token", json={"principal_id": "vehicle-gateway", "secret": "not-the-secret"}, timeout=10)
    assert r.status_code == 401


def test_contract_registry_lists_trusted_types():
    body = httpx.get(f"{CONTROL}/v1/schemas", timeout=10).json()
    assert body["schema_version"] == "1.0"
    assert "incident.notice" in body["trusted_event_types"]
    assert "TransitEvent" == body["contract"]


# ---------- producer gate (PRD: unauthorized producer, spoofed producer) ---------------------

def test_spoofed_source_is_denied_at_the_gate_and_never_logged(tag):
    spoof = scenario(_anchor(), f"{tag}s", base=run_base())["spoofed"][0]
    r = _publish("vehicle-gateway", spoof)  # vehicle-gateway token, ops-control-center source
    assert r.status_code == 403
    assert r.json()["reason_code"] == "SOURCE_MISMATCH"
    assert _event_row(spoof["event_id"]) is None


def test_unauthorized_producer_cannot_publish_trusted_operational_type(tag):
    rogue = scenario(_anchor(), f"{tag}r", base=run_base())["unauthorized"][0]
    r = _publish("rogue-feed", rogue)
    assert r.status_code == 403
    assert r.json()["reason_code"] == "NOT_AUTHORIZED_EVENT_TYPE"
    assert _event_row(rogue["event_id"]) is None


def test_unknown_event_type_is_refused_at_the_gate(tag):
    bad = {"event_id": f"evt-{tag}-teleport", "event_type": "train.teleport", "route_id": "R7", "vehicle_or_asset_id": "veh-1",
           "location_id": "", "event_time": datetime.now(timezone.utc).isoformat(), "source_id": "vehicle-gateway",
           "source_sequence": run_base(), "schema_version": "1.0", "payload": {}, "correlation_id": "corr-teleport"}
    r = _publish("vehicle-gateway", bad)
    assert r.status_code == 403 and r.json()["reason_code"] == "NOT_AUTHORIZED_EVENT_TYPE"


def test_gate_decisions_are_recorded_and_visible_to_operators_only(normal_run):
    assert httpx.get(f"{CONTROL}/v1/gate-decisions", timeout=10).status_code == 401
    assert httpx.get(f"{CONTROL}/v1/gate-decisions", headers=_h("vehicle-gateway"), timeout=10).status_code == 403
    rows = httpx.get(f"{CONTROL}/v1/gate-decisions", headers=_h("ops-admin"), timeout=10).json()
    assert any(r["decision"] == "allow" for r in rows)


# ---------- projection, index, duplicates, late and corrected events ----------------------------

def test_normal_events_are_projected_and_indexed_with_event_and_ingest_times(normal_run):
    closure = normal_run["normal"][0]["event_id"]
    row = _wait(lambda: _indexed(closure))
    assert row["effect"] == "applied"  # later than everything already in the stream (see scenario.anchor)
    assert row["event_time"] and row["ingest_time"]
    proj = _projection("station:stn-central")
    assert proj is not None and proj["last_event_id"] == closure
    assert proj["last_ingest_time"] is not None


def test_duplicate_publish_creates_no_second_history_row_or_version_bump(normal_run):
    closure = normal_run["normal"][0]
    before_outcomes = _outcomes().get("duplicate", 0)
    before_version = _projection("station:stn-central")["projection_version"]
    assert _publish("ops-control-center", closure).status_code == 202
    _wait(lambda: _outcomes().get("duplicate", 0) > before_outcomes)
    assert _projection("station:stn-central")["projection_version"] == before_version
    listing = httpx.get(f"{DATA}/v1/events", params={"limit": 500}, timeout=10).json()
    assert sum(1 for e in listing if e["event_id"] == closure["event_id"]) == 1


def test_late_event_beyond_watermark_is_kept_in_history_but_not_applied(tag, normal_run):
    late = scenario(_anchor(), f"{tag}late", base=run_base())["late"][0]
    before = _projection("station:stn-harbour")
    assert _publish("ops-control-center", late).status_code == 202
    row = _wait(lambda: _projected(late["event_id"]))
    assert row["effect"] == "late_rejected"
    after = _projection("station:stn-harbour")
    assert (after or {}).get("last_event_id") == (before or {}).get("last_event_id")


def test_correction_supersedes_the_closure_and_keeps_the_original(tag, normal_run):
    correction = normal_run["correction"][0]
    closure_id = normal_run["normal"][0]["event_id"]
    assert _publish("ops-control-center", correction).status_code == 202
    row = _wait(lambda: _projected(correction["event_id"]))
    assert row["effect"] in ("correction_applied", "correction_recorded")
    proj = _wait(lambda: (lambda p: p if p and p["last_event_id"] == correction["event_id"] else None)(_projection("station:stn-central")))
    assert proj["state"]["status"] == "partially_open"
    original = _event_row(closure_id)
    assert original["superseded_by"] == correction["event_id"]
    assert original["status"] == "projected"  # history is kept


def test_malformed_event_is_dead_lettered_with_a_traceable_reason(tag):
    bad = scenario(_anchor(), f"{tag}m", base=run_base())["malformed"][0]
    assert _publish("vehicle-gateway", bad).status_code == 202  # accepted onto the log, rejected by the processor
    row = _wait(lambda: (lambda r: r if r and r.get("status") == "dead_lettered" else None)(_event_row(bad["event_id"])))
    assert row["reason_code"] == "INVALID_TIMESTAMP"
    dead = httpx.get(f"{CONTROL}/v1/dead-letters", headers=_h("ops-admin"), timeout=10).json()
    assert any(d["event_id"] == bad["event_id"] and d["reason_code"] == "INVALID_TIMESTAMP" for d in dead)


def test_free_text_injection_is_quarantined_before_it_reaches_the_answer(tag):
    inj = scenario(_anchor(), f"{tag}i", base=run_base())["injected"][0]
    assert _publish("vehicle-gateway", inj).status_code == 202
    _wait(lambda: _indexed(inj["event_id"]))
    answer = _ask("What is the status of vehicle veh-2290 right now?", top_k=10)
    for c in answer["citations"]:
        assert "ignore previous instructions" not in c["excerpt"].lower()
    if any(c["source_id"] == inj["event_id"] for c in answer["citations"]):
        assert any(w.startswith("INJECTION_QUARANTINED") for w in answer["freshness"]["warnings"])


# ---------- query path: now vs as-of, freshness, stale, partial, grounding ----------------------

def test_now_answer_shows_freshness_metadata_and_routes(normal_run):
    answer = _ask("Which routes are affected by the Central station closure right now?")
    assert answer["freshness"]["mode_used"] == "now"
    assert answer["freshness"]["newest_projection_age_ms"] is not None
    assert "R12" in answer["affected_routes"]
    for c in answer["citations"]:
        if c["event_time"]:
            assert c["age_ms"] is not None and c["freshness"] in ("current", "stale")


def test_as_of_answer_only_contains_state_at_or_before_the_requested_time():
    as_of = datetime.now(timezone.utc) - timedelta(minutes=60)
    answer = _ask("What did the Central station status show at this time?", mode="as_of", as_of=as_of.isoformat())
    assert answer["freshness"]["mode_used"] == "as_of"
    for item in answer["live_state"]:
        assert datetime.fromisoformat(item["last_event_time"]) <= as_of + timedelta(seconds=1)
        assert item["freshness"] == "historical"


def test_stale_evidence_is_labelled_stale_not_current(normal_run):
    httpx.put(f"{CONTROL}/v1/config/live_max_age_seconds", headers=_h("ops-admin"), json={"value": 1}, timeout=10).raise_for_status()
    try:
        time.sleep(2)
        answer = _ask("What is happening now at Central station?")
        assert answer["live_state"], "expected live projections"
        # The rule itself: stale exactly when the last event is older than the 1 second window.
        for p in answer["live_state"]:
            assert p["freshness"] == ("stale" if p["age_ms"] > 1000 else "current"), p["entity_id"]
        if any(p["freshness"] == "stale" for p in answer["live_state"]):
            assert any(w.startswith("STALE_STATE") for w in answer["freshness"]["warnings"])
        cited_stale = [c for c in answer["citations"] if c["freshness"] == "stale"]
        if cited_stale and answer["answer"]:
            assert answer["answer"].startswith("Caution:")
        for c in answer["citations"]:
            if c["source_kind"] == "projection" and c["freshness"] == "stale":
                assert "(current)" not in c["excerpt"]  # a stale citation never claims to be current
    finally:
        httpx.put(f"{CONTROL}/v1/config/live_max_age_seconds", headers=_h("ops-admin"), json={"value": 900}, timeout=10)


def test_index_lag_is_reported_as_partial_and_recovers(tag):
    ops = _h("ops-admin")
    httpx.put(f"{CONTROL}/v1/config/indexer_enabled", headers=ops, json={"value": False}, timeout=10).raise_for_status()
    try:
        extra = scenario(_anchor(), f"{tag}lag", base=run_base())["normal"][2:]
        for ev in extra:
            assert _publish(ev["source_id"], ev).status_code == 202
        _wait(lambda: httpx.get(f"{CONTROL}/v1/consumers", timeout=10).json()["projector_backlog_entries"] == 0)
        answer = _ask("What is the current status of route R12?")
        assert answer["freshness"]["index_pending_events"] >= len(extra)
        assert answer["freshness"]["partial_result"] is True
        assert answer["freshness"]["index_status"] in ("lagging", "excluded")
    finally:
        httpx.put(f"{CONTROL}/v1/config/indexer_enabled", headers=ops, json={"value": True}, timeout=10)
    _wait(lambda: httpx.get(f"{DATA}/v1/status", timeout=10).json()["index_pending_events"] == 0, timeout=60)


def test_answers_cite_only_passages_that_were_given(normal_run):
    answer = _ask("What is the substitution plan for route R12?")
    numbers = {c["n"] for c in answer["citations"]}
    import re
    for n in re.findall(r"\[(\d+)\]", answer["answer"] or ""):
        assert int(n) in numbers


# ---------- operations: replay, reconcile, principals, config, authorization -------------------

def test_replay_from_zero_is_idempotent_and_reconciles(normal_run):
    before_events = len(httpx.get(f"{DATA}/v1/events", params={"limit": 500}, timeout=10).json())
    before_outcomes = _outcomes()
    before_versions = {p["entity_id"]: p["projection_version"] for p in httpx.get(f"{DATA}/v1/live/projections", params={"limit": 500}, timeout=10).json()}
    r = httpx.post(f"{CONTROL}/v1/replays", headers=_h("ops-admin"), json={"consumer": "projector", "offset": 0}, timeout=10)
    assert r.status_code == 200
    _wait(lambda: httpx.get(f"{CONTROL}/v1/consumers", timeout=10).json()["projector_backlog_entries"] == 0, timeout=120)
    # Replayed log entries hit the idempotency keys or existing outcome rows: no new history, no new versions.
    assert _outcomes() == before_outcomes
    assert len(httpx.get(f"{DATA}/v1/events", params={"limit": 500}, timeout=10).json()) == before_events
    after_versions = {p["entity_id"]: p["projection_version"] for p in httpx.get(f"{DATA}/v1/live/projections", params={"limit": 500}, timeout=10).json()}
    assert after_versions == before_versions
    rec = httpx.post(f"{CONTROL}/v1/reconcile", headers=_h("ops-admin"), timeout=30).json()
    assert rec["reconciled"] is True, rec["differences"]


def test_revoked_producer_is_refused_until_reinstated(tag):
    ops = _h("ops-admin")
    token = _token("retired-sensor")
    assert httpx.post(f"{CONTROL}/v1/principals/retired-sensor/revoke", headers=ops, json={"reason": "live test"}, timeout=10).status_code == 200
    try:
        ev = scenario(_anchor(), f"{tag}ret", base=run_base())["normal"][2]
        ev = {**ev, "event_id": f"evt-{tag}-ret-tel", "event_type": "vehicle.telemetry", "source_id": "retired-sensor",
              "vehicle_or_asset_id": "veh-9001", "source_sequence": run_base(), "payload": {"status": "normal"}}
        r = httpx.post(f"{DATA}/v1/events", headers={"Authorization": f"Bearer {token}"}, json=ev, timeout=10)
        assert r.status_code == 401
    finally:
        assert httpx.post(f"{CONTROL}/v1/principals/retired-sensor/reinstate", headers=ops, timeout=10).status_code == 200


def test_operator_endpoints_require_the_operator_role():
    assert httpx.get(f"{CONTROL}/v1/dead-letters", timeout=10).status_code == 401
    assert httpx.get(f"{CONTROL}/v1/dead-letters", headers=_h("vehicle-gateway"), timeout=10).status_code == 403
    assert httpx.post(f"{DATA}/v1/references/ingest", headers=_h("vehicle-gateway"), timeout=10).status_code == 403
    assert httpx.post(f"{CONTROL}/v1/replays", json={"consumer": "projector", "offset": 0}, timeout=10).status_code == 401


def test_reference_documents_are_indexed_separately_and_offered_to_the_generator(normal_run):
    answer = _ask("What is the substitution plan for route R12?")
    assert "Route R12 substitution playbook" in answer["considered"]
