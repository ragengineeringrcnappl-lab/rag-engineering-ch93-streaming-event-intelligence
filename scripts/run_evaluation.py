"""Measures the running stack and writes docs/evaluation-results.json. Standard library only.

Usage (stack running with `docker compose up -d`):
  python3 scripts/run_evaluation.py                 # all phases, including the processor stop/start recovery test
  python3 scripts/run_evaluation.py --skip-recovery # keeps the processor running

Every number in the report comes from this output. Synthetic events only.
"""

from __future__ import annotations

import argparse
import json
import math
import statistics
import subprocess
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "backend"))
from app.simulation.scenario import anchor, run_base, scenario  # noqa: E402

CONTROL = "http://localhost:8104"
DATA = "http://localhost:8105"
FIXTURES = ROOT / "backend" / "data" / "fixtures"
SECRETS = {p["principal_id"]: p["secret"] for p in json.loads((FIXTURES / "principals.json").read_text())["principals"]}


def call(url, method="GET", body=None, token=None, timeout=30):
    import urllib.error
    import urllib.request

    req = urllib.request.Request(url, method=method, data=json.dumps(body).encode() if body is not None else None,
                                 headers={"Content-Type": "application/json", **({"Authorization": f"Bearer {token}"} if token else {})})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, json.loads(r.read() or b"null")
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read() or b"null")


_tokens: dict[str, str] = {}


def token(pid: str) -> str:
    if pid not in _tokens:
        _tokens[pid] = call(f"{CONTROL}/v1/auth/token", "POST", {"principal_id": pid, "secret": SECRETS[pid]})[1]["access_token"]
    return _tokens[pid]


def publish(event: dict, as_source: str | None = None):
    pid = as_source or event["source_id"]
    t0 = time.perf_counter()
    status, body = call(f"{DATA}/v1/events", "POST", event, token=token(pid))
    return status, body, t0, time.perf_counter()


def percentile(values, p):
    if not values:
        return None
    ordered = sorted(values)
    k = max(0, min(len(ordered) - 1, math.ceil(p / 100 * len(ordered)) - 1))
    return round(ordered[k], 3)


def status():
    return call(f"{DATA}/v1/status")[1]


def consumers():
    return call(f"{CONTROL}/v1/consumers")[1]


def wait_until(fn, timeout=60.0, every=0.05):
    deadline = time.time() + timeout
    while time.time() < deadline:
        value = fn()
        if value:
            return value
        time.sleep(every)
    return None


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--skip-recovery", action="store_true", help="do not stop and restart the processor")
    parser.add_argument("--telemetry", type=int, default=60, help="events in the latency phase")
    args = parser.parse_args()
    results: dict = {"run_started": datetime.now(timezone.utc).isoformat(), "phases": {}}
    tag = uuid.uuid4().hex[:6]

    # ---- Phase 1: ingestion latency, consumer lag, streaming vs batch -----------------------
    st = status()
    newest = st.get("watermark_event_time")
    base_time = anchor(datetime.fromisoformat(newest) if newest else None)
    telemetry = []
    sent = []
    for i in range(args.telemetry):
        ev = {"event_id": f"evt-eval-{tag}-t{i:03d}", "event_type": "vehicle.telemetry", "vehicle_or_asset_id": f"veh-eval-{tag}-{i:03d}",
              "route_id": "R12", "location_id": "", "event_time": (base_time + timedelta(milliseconds=i * 10)).isoformat(),
              "source_id": "vehicle-gateway", "source_sequence": run_base() + i, "schema_version": "1.0",
              "payload": {"status": "normal", "summary": "Eval telemetry."}, "correlation_id": f"corr-eval-{tag}-{i}"}
        status_code, body, t0, t1 = publish(ev)
        assert status_code == 202, body
        telemetry.append(ev)
        sent.append({"event_id": ev["event_id"], "accepted_at": time.time(), "ack_ms": (t1 - t0) * 1000})

    backlog_samples = []
    deadline = time.time() + 90
    while time.time() < deadline:
        c = consumers()
        backlog_samples.append(c["projector_backlog_entries"])
        if c["projector_backlog_entries"] == 0:
            break
        time.sleep(0.05)
    drain_seconds = None if not backlog_samples or backlog_samples[-1] else round(time.time() - sent[-1]["accepted_at"], 3)

    indexed_at = {}
    deadline = time.time() + 120
    while len(indexed_at) < len(sent) and time.time() < deadline:
        for item in sent:
            if item["event_id"] in indexed_at:
                continue
            row = call(f"{DATA}/v1/events/{item['event_id']}")[1]
            if row and row.get("indexed"):
                indexed_at[item["event_id"]] = time.time()
        time.sleep(0.05)
    searchable_ms = [(indexed_at[s["event_id"]] - s["accepted_at"]) * 1000 for s in sent if s["event_id"] in indexed_at]
    ack_ms = [s["ack_ms"] for s in sent]

    # Batch refresh on the same arrival schedule: a batch job every 60 s makes an event visible at the next minute boundary.
    batch_delay_s = []
    for s in sent:
        t = s["accepted_at"]
        batch_delay_s.append(math.ceil(t / 60.0) * 60.0 - t)
    results["phases"]["ingest_and_index"] = {
        "events": len(sent),
        "gate_ack_ms": {"p50": percentile(ack_ms, 50), "p95": percentile(ack_ms, 95), "max": round(max(ack_ms), 3)},
        "event_to_searchable_ms": {"p50": percentile(searchable_ms, 50), "p95": percentile(searchable_ms, 95),
                                   "max": round(max(searchable_ms), 3), "measured": len(searchable_ms)},
        "consumer_lag": {"max_backlog_entries": max(backlog_samples or [0]), "drain_seconds_after_last_ack": drain_seconds},
        "batch_refresh_60s_simulated": {"note": "same arrival times, next 60 s batch boundary",
                                        "mean_delay_s": round(statistics.mean(batch_delay_s), 2),
                                        "p95_delay_s": percentile(batch_delay_s, 95)},
    }

    # ---- Phase 2: duplicates --------------------------------------------------------------
    before_versions = {p["entity_id"]: p["projection_version"] for p in call(f"{DATA}/v1/live/projections?limit=500")[1]}
    before = consumers()["outcomes"]
    dups = telemetry[:20]
    for ev in dups:
        publish(ev)
    wait_until(lambda: consumers()["outcomes"].get("duplicate", 0) >= before.get("duplicate", 0) + len(dups) or None, timeout=60)
    after = consumers()["outcomes"]
    after_versions = {p["entity_id"]: p["projection_version"] for p in call(f"{DATA}/v1/live/projections?limit=500")[1]}
    changed = [k for k in before_versions if k.startswith("vehicle:veh-eval-" + tag) and after_versions.get(k) != before_versions[k]]
    results["phases"]["duplicates"] = {
        "duplicates_sent": len(dups),
        "duplicates_absorbed": after.get("duplicate", 0) - before.get("duplicate", 0),
        "projection_versions_changed": len(changed),
        "duplicate_rate_of_publishes": round(len(dups) / (len(sent) + len(dups)), 4),
    }

    # ---- Phase 3: late, correction, malformed -------------------------------------------
    late = scenario(base_time, f"ev{tag}", base=run_base())
    late_outcomes = []
    for ev in late["late"]:
        publish(ev)
        late_outcomes.append(wait_until(lambda e=ev: (lambda r: r.get("effect") if r and r.get("status") == "projected" else None)(call(f"{DATA}/v1/events/{e['event_id']}")[1]), timeout=30))
    for ev in late["normal"]:
        publish(ev)
    closure = late["normal"][0]
    wait_until(lambda: (call(f"{DATA}/v1/events/{closure['event_id']}")[1] or {}).get("indexed"), timeout=60)
    t_correction = time.perf_counter()
    publish(late["correction"][0])
    propagated = wait_until(lambda: (lambda p: (p or {}).get("last_event_id") == late["correction"][0]["event_id"])(
        next((r for r in call(f"{DATA}/v1/live/projections?limit=500")[1] if r["entity_id"] == "station:stn-central"), None)), timeout=60)
    correction_ms = round((time.perf_counter() - t_correction) * 1000, 2) if propagated else None
    reasons = []
    for ev in late["malformed"]:
        status_code, body, _t0, _t1 = publish(ev)
        if status_code != 202:  # refused at the gate: the reason comes from the gate, nothing reaches the log
            reasons.append(f"gate:{body.get('reason_code')}")
            continue
        row = wait_until(lambda e=ev: (lambda r: r if r and r.get("status") == "dead_lettered" else None)(call(f"{DATA}/v1/events/{e['event_id']}")[1]), timeout=60)
        reasons.append(row["reason_code"] if row else "not dead-lettered")
    results["phases"]["late_correction_malformed"] = {
        "late_events_effect": late_outcomes,
        "correction_propagation_ms": correction_ms,
        "malformed_reason_codes": reasons,
    }

    # ---- Phase 4: groundedness on the evaluation set -------------------------------------
    queries = json.loads((FIXTURES / "eval_queries.json").read_text())["queries"]
    rows = []
    supported = answered = withheld = 0
    latencies = []
    for q in queries:
        body = {"question": q["question"], "mode": q["mode"], "top_k": 6}
        if q["mode"] == "as_of":
            body["as_of"] = (datetime.now(timezone.utc) - timedelta(minutes=2)).isoformat()
        s, res = call(f"{DATA}/v1/ask", "POST", body)
        latencies.append(res["latency_ms"])
        cited_text = " ".join(c["excerpt"] for c in res["citations"]).lower()
        ok = all(k.lower() in cited_text for k in q["expect"])
        supported += ok
        answered += bool(res["answer"])
        withheld += (not res["answer"]) and res["answer_source"].startswith("withheld")
        rows.append({"id": q["id"], "answered": bool(res["answer"]), "citations": len(res["citations"]),
                     "keywords_in_cited_evidence": ok, "warnings": [w.split(":")[0] for w in res["freshness"]["warnings"]]})
    results["phases"]["groundedness"] = {
        "queries": len(queries),
        "answers_with_verified_citations": answered,
        "withheld_no_verifiable_citation": withheld,
        "evidence_supports_expected_keywords": supported,
        "support_rate": round(supported / len(queries), 3),
        "query_latency_ms": {"p50": percentile(latencies, 50), "p95": percentile(latencies, 95)},
        "rows": rows,
        "note": "Keyword proxy: expected keywords must appear in the cited excerpts. It is not a human or LLM judge.",
    }

    # ---- Phase 5: index lag is reported as partial, then recovers --------------------------
    httpx_put = lambda key, val: call(f"{CONTROL}/v1/config/{key}", "PUT", {"value": val}, token=token("ops-admin"))  # noqa: E731
    httpx_put("indexer_enabled", False)
    lag_events = [dict(e, event_id=f"{e['event_id']}-lag", source_sequence=e["source_sequence"] + 5000) for e in telemetry[20:30]]
    for ev in lag_events:
        publish(ev)
    wait_until(lambda: consumers()["projector_backlog_entries"] == 0, timeout=60)
    ans = call(f"{DATA}/v1/ask", "POST", {"question": "What is the current status of route R12?"})[1]
    partial = {"index_pending_events": ans["freshness"]["index_pending_events"], "partial_result": ans["freshness"]["partial_result"],
               "index_status": ans["freshness"]["index_status"]}
    t_recover = time.perf_counter()
    httpx_put("indexer_enabled", True)
    caught_up = wait_until(lambda: call(f"{DATA}/v1/status")[1]["index_pending_events"] == 0, timeout=120)
    partial["index_catch_up_seconds"] = round(time.perf_counter() - t_recover, 3) if caught_up else None
    results["phases"]["index_lag"] = partial

    # ---- Phase 6: broker recovery (processor stopped, then restarted) ---------------------
    if not args.skip_recovery:
        def dead_count():
            return len(call(f"{CONTROL}/v1/dead-letters?limit=500", token=token("ops-admin"))[1])

        dead_before = dead_count()
        subprocess.run(["docker", "compose", "stop", "processor"], cwd=ROOT, check=True, capture_output=True)
        recovery_events = [dict(e, event_id=f"{e['event_id']}-rec", source_sequence=e["source_sequence"] + 9000) for e in telemetry[30:60]]
        for ev in recovery_events:
            publish(ev)
        backlog_while_down = consumers()["projector_backlog_entries"]
        t_start = time.perf_counter()
        subprocess.run(["docker", "compose", "start", "processor"], cwd=ROOT, check=True, capture_output=True)
        drained = wait_until(lambda: consumers()["projector_backlog_entries"] == 0, timeout=180, every=0.2)
        results["phases"]["broker_recovery"] = {
            "events_published_while_processor_down": len(recovery_events),
            "backlog_while_down": backlog_while_down,
            "recovery_seconds_to_zero_backlog": round(time.perf_counter() - t_start, 3) if drained else None,
            "dead_letters_added_by_recovery": dead_count() - dead_before,
        }

    # ---- Phase 7: reconciliation ---------------------------------------------------------------
    rec = call(f"{CONTROL}/v1/reconcile", "POST", token=token("ops-admin"))[1]
    results["phases"]["reconcile"] = {"reconciled": rec["reconciled"], "live_entities": rec["live_entities"],
                                      "replayed_entities": rec["replayed_entities"], "events_replayed": rec["events_replayed"]}
    results["run_finished"] = datetime.now(timezone.utc).isoformat()
    out = ROOT / "docs" / "evaluation-results.json"
    out.write_text(json.dumps(results, indent=2), encoding="utf-8")
    print(json.dumps({k: v for k, v in results["phases"].items() if k != "groundedness"}, indent=2))
    print(f"groundedness: {supported}/{len(queries)} keyword-supported, {answered} answered, {withheld} withheld")
    print(f"written {out}")


if __name__ == "__main__":
    main()
