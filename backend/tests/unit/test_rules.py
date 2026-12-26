"""Ordering, watermark, correction and replay rules (PRD sections 4, 7, 10)."""

import random
from datetime import timedelta

from app.streaming import rules
from tests.unit.harness import NOW, MemoryStream, raw_event
from app.agents.schema_validation_agent import validate_raw


def ev(event_id, minutes, seq, *, etype="incident.notice", location="stn-central", payload=None, source="ops-control-center"):
    raw = raw_event(event_id, etype, source, seq, NOW - timedelta(minutes=minutes), location=location,
                    payload=payload or {"status": "closed"})
    event, reason, _ = validate_raw(raw, NOW)
    assert reason is None, reason
    d = event.model_dump()
    d["ingest_time"] = NOW
    return d


def test_first_event_is_applied_and_projection_starts_at_version_one():
    e = ev("evt-1", 10, 1)
    effect = rules.classify(e, None, None, None)
    assert effect == "applied"
    proj = rules.apply_event(None, e)
    assert proj["entity_id"] == "station:stn-central"
    assert proj["projection_version"] == 1
    assert proj["freshness_lag_ms"] == 10 * 60 * 1000


def test_newer_event_replaces_state_and_bumps_version():
    first = ev("evt-1", 30, 1)
    proj = rules.apply_event(None, first)
    second = ev("evt-2", 5, 2, payload={"status": "open"})
    assert rules.classify(second, proj, None, first["event_time"]) == "applied"
    proj = rules.apply_event(proj, second)
    assert proj["state"]["status"] == "open"
    assert proj["projection_version"] == 2


def test_older_event_inside_window_is_superseded_out_of_order_and_never_overwrites():
    newer = ev("evt-new", 5, 2, payload={"status": "open"})
    proj = rules.apply_event(None, newer)
    older = ev("evt-old", 9, 1)  # 4 minutes older, inside the 5 minute window
    watermark = rules.watermark_for(newer["event_time"], 300)
    assert rules.classify(older, proj, watermark, newer["event_time"]) == "superseded_out_of_order"


def test_event_older_than_watermark_is_late_rejected_but_kept_in_history():
    stream = MemoryStream(principals={})
    stream.principals = {"ops-control-center": {"principal_id": "ops-control-center", "kind": "producer",
                                                "status": "active", "allowed_event_types": ["incident.notice"]}}
    stream.publish("ops-control-center", raw_event("evt-now", "incident.notice", "ops-control-center", 1, NOW - timedelta(minutes=1), location="stn-a"))
    stream.publish("ops-control-center", raw_event("evt-3h", "incident.notice", "ops-control-center", 2, NOW - timedelta(hours=3), location="stn-a", payload={"status": "open"}))
    stream.process()
    assert stream.events["evt-3h"]["effect"] == "late_rejected"
    assert stream.projections["station:stn-a"]["last_event_id"] == "evt-now"


def test_event_inside_window_but_newer_than_max_is_applied_late_not_rejected():
    seen = ev("evt-seen", 1, 5)
    proj = rules.apply_event(None, ev("evt-prev", 20, 4, payload={"status": "open"}))
    late_but_ok = ev("evt-within", 3, 6, payload={"status": "closed"})
    watermark = rules.watermark_for(seen["event_time"], 300)
    assert rules.classify(late_but_ok, proj, watermark, seen["event_time"]) == "applied_late"


def test_correction_of_current_state_supersedes_even_when_late_and_keeps_history():
    original = ev("evt-closed", 40, 1)
    proj = rules.apply_event(None, original)
    correction = ev("evt-fix", 1, 9, etype="incident.correction",
                    payload={"status": "partially_open", "supersedes_event_id": "evt-closed"})
    watermark = rules.watermark_for(NOW, 300)  # the correction is older than the watermark, yet it still applies
    assert rules.classify(correction, proj, watermark, NOW) == "correction_applied"
    proj = rules.apply_event(proj, correction)
    assert proj["state"]["status"] == "partially_open"
    assert proj["last_event_id"] == "evt-fix"


def test_correction_of_a_superseded_event_is_recorded_only():
    current = rules.apply_event(None, ev("evt-current", 2, 3, payload={"status": "open"}))
    correction = ev("evt-late-fix", 30, 4, etype="incident.correction",
                    payload={"status": "closed", "supersedes_event_id": "evt-old-thing"})
    assert rules.classify(correction, current, None, NOW) == "correction_recorded"


def test_watermark_is_max_event_time_minus_lateness():
    t = NOW
    assert rules.watermark_for(t, 300) == t - timedelta(seconds=300)
    assert rules.watermark_for(None, 300) is None


def test_arrival_order_does_not_change_final_state_for_ordinary_events():
    """Without a watermark, last-writer-wins by (event_time, sequence, id) is order independent:
    every arrival order ends on the newest event, with the same version count."""
    events = [ev(f"evt-{i}", 60 - i * 3, i + 1, payload={"status": f"s{i}"}) for i in range(8)]
    newest = max(events, key=rules.order_key)
    for seed in range(20):
        shuffled = events[:]
        random.Random(seed).shuffle(shuffled)
        proj = None
        applied = 0
        for e in shuffled:
            effect = rules.classify(e, proj, None, None)
            if effect in rules.APPLIED_EFFECTS:
                proj = rules.apply_event(proj, e)
                applied += 1
        assert proj["last_event_id"] == newest["event_id"]
        assert proj["state"]["status"] == newest["payload"]["status"]
        assert proj["projection_version"] == applied


def test_replay_fold_matches_live_projection_for_same_log():
    stream = MemoryStream(principals={"ops-control-center": {"principal_id": "ops-control-center", "kind": "producer",
                                                            "status": "active", "allowed_event_types": ["incident.notice", "incident.correction"]},
                                      "vehicle-gateway": {"principal_id": "vehicle-gateway", "kind": "producer",
                                                          "status": "active", "allowed_event_types": ["vehicle.telemetry"]}})
    stream.publish("ops-control-center", raw_event("evt-a", "incident.notice", "ops-control-center", 1, NOW - timedelta(minutes=30), location="stn-a", payload={"status": "closed"}))
    stream.publish("vehicle-gateway", raw_event("evt-b", "vehicle.telemetry", "vehicle-gateway", 1, NOW - timedelta(minutes=5), location="", asset="veh-1", payload={"status": "delayed"}))
    stream.publish("ops-control-center", raw_event("evt-a", "incident.notice", "ops-control-center", 1, NOW - timedelta(minutes=30), location="stn-a", payload={"status": "closed"}))
    stream.publish("ops-control-center", raw_event("evt-c", "incident.correction", "ops-control-center", 2, NOW - timedelta(minutes=2), location="stn-a", payload={"status": "open", "supersedes_event_id": "evt-a"}))
    stream.process()
    live = {k: {**v} for k, v in stream.projections.items()}
    assert rules.diff_projections(live, stream.replay()) == []
    assert stream.outcomes.count("duplicate") == 1
    assert len(stream.events) == 3
