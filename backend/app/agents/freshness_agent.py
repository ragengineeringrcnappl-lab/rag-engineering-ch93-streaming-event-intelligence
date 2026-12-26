"""Freshness agent. Turns retrieval results into labelled evidence passages and a freshness summary.

Rules:
  * A projection or event older than live_max_age is labelled STALE and its text says "last reported",
    never "currently".
  * Conflicting statuses for one entity from different sources inside the conflict window are reported.
  * Index lag is reported as partial results. With the guard on and lag past the threshold, vector
    evidence is excluded from "now" answers and the live projection is the only source.
  * Injection-flagged notes are quarantined (the indexer stored the safe text) and the flag is surfaced."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from app.streaming import rules


def build(
    *, now: datetime, mode: str, as_of: datetime | None, projections: list[dict[str, Any]],
    events: list[dict[str, Any]] | None, references: list[dict[str, Any]], pending: int,
    cfg: dict[str, Any], guard_enabled: bool, top_k: int,
) -> dict[str, Any]:
    live_max_age = int(cfg["live_max_age_seconds"])
    conflict_window = int(cfg["conflict_window_seconds"])
    max_lag = int(cfg["index_max_lag_events"])
    warnings: list[str] = []

    if mode == "now" and events is not None:
        if pending > max_lag and guard_enabled:
            index_status, events = "excluded", []
            warnings.append(f"INDEX_EXCLUDED: {pending} events are not yet searchable, so vector evidence was left out")
        elif pending > 0:
            index_status = "lagging"
            warnings.append(f"INDEX_LAG: the newest {pending} events may not appear in narrative evidence yet")
        else:
            index_status = "ok"
    else:
        index_status = "not_used" if events is None else ("lagging" if pending else "ok")
        if events is not None and pending:
            warnings.append(f"INDEX_LAG: {pending} events may be missing from historical evidence")

    passages: list[dict[str, Any]] = []
    for p in projections[:8]:
        status = p["state"].get("status", "unknown")
        when = p["last_event_time"].isoformat()
        label = p.get("freshness", "historical")
        if label == "stale":
            warnings.append(f"STALE_STATE: {p['entity_id']} was last reported {when}, outside the {live_max_age}s window")
            lead = f"Last reported {when} (STALE, not confirmed as current)"
        elif label == "historical":
            lead = f"As of {as_of.isoformat() if as_of else when}"
        else:
            lead = f"Last reported {when} (current)"
        summary = str(p["state"].get("summary", "")).strip()
        routes = ", ".join(p["route_ids"]) or "none"
        passages.append({
            "kind": "projection", "source_id": p["entity_id"], "title": f"{p['entity_id']} ({p['state'].get('event_type')})",
            "content": f"{lead}: {p['entity_id']} status {status}. {summary} Affected routes: {routes}.",
            "event_time": p["last_event_time"], "ingest_time": p["last_ingest_time"],
            "source_version": f"v{p['projection_version']}",
            "freshness": label, "age_ms": p.get("age_ms"), "superseded": False, "injection_flags": [],
            "status": status, "entity_id": p["entity_id"], "event_id": p["last_event_id"],
            "event_type": p["state"].get("event_type"), "source": p["state"].get("source_id"),
        })

    flagged_any = False
    conflict_inputs: list[dict[str, Any]] = []
    for e in events or []:
        payload = e.get("payload") or {}
        status = payload.get("status")
        label = "historical" if mode == "as_of" else rules.freshness_label(e["event_time"], now, live_max_age)
        if label == "stale":
            warnings.append(f"STALE_EVIDENCE: {e['event_id']} reported {e['event_time'].isoformat()}")
        flags = list(e.get("injection_flags") or [])
        if flags:
            flagged_any = True
        if e.get("effect") in rules.HISTORY_ONLY_EFFECTS and mode == "now":
            continue
        superseded = bool(e.get("superseded"))
        passages.append({
            "kind": "event", "source_id": e["event_id"],
            "title": f"{e['event_type']} · {e['effect']}" + (" · superseded" if superseded else ""),
            "content": e["content"], "event_time": e["event_time"], "ingest_time": e["ingest_time"],
            "source_version": f"index-v{e.get('index_version', 1)}", "freshness": label,
            "age_ms": int((now - e["event_time"]).total_seconds() * 1000) if mode == "now" else None,
            "superseded": superseded, "injection_flags": flags, "status": status, "entity_id": e["entity_id"],
            "event_id": e["event_id"], "event_type": e["event_type"], "source": e["source_id"],
        })
        conflict_inputs.append({
            "entity_id": e["entity_id"], "event_id": e["event_id"], "event_type": e["event_type"],
            "source_id": e["source_id"], "event_time": e["event_time"], "status": status,
        })
    if flagged_any:
        warnings.append("INJECTION_QUARANTINED: instruction-like text in a free-text note was withheld")

    conflicts = rules.detect_conflicts(conflict_inputs, conflict_window)
    for c in conflicts:
        warnings.append(f"CONFLICT: {c['entity_id']} reports {c['statuses']} from {c['sources']}")

    for r in references[:top_k]:
        passages.append({
            "kind": "reference", "source_id": f"{r['doc_id']}#{r['chunk_index']}", "title": r["title"],
            "content": r["content"], "event_time": None, "ingest_time": None,
            "source_version": f"doc-v{r['doc_version']}", "freshness": "reference", "age_ms": None,
            "superseded": False, "injection_flags": [], "status": None, "entity_id": None,
            "event_id": None, "event_type": None, "source": "reference",
        })

    newest = min((p["age_ms"] for p in projections if p.get("age_ms") is not None), default=None)
    partial = pending > 0 or index_status == "excluded"
    summary = {
        "now": now, "mode_used": mode, "as_of": as_of, "newest_projection_age_ms": newest,
        "index_pending_events": pending, "index_status": index_status, "partial_result": partial,
        "warnings": sorted(set(warnings)),
    }
    if not passages:
        summary["warnings"].append("NO_EVIDENCE: nothing matched in the requested scope")
    return {"passages": passages, "freshness": summary, "conflicts": conflicts}
