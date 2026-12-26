"""Pure stream-processing rules. No database, no network: the projector, the indexer, the
replay agent and the unit tests all call these functions, so live processing and replay
cannot drift apart.

Policy summary (documented in docs/ADR-001 and shown in the UI "About" page):
  * Entity projection is last-writer-wins by (event_time, source_sequence, event_id).
  * Watermark = max event_time seen so far minus allowed_lateness. An ordinary event older
    than the watermark is recorded in history as `late_rejected` and never changes the state.
  * An event inside the lateness window that is older than the current state is recorded as
    `superseded_out_of_order`. An event inside the window that is newer than max_seen but
    older than the newest event seen is applied and tagged `applied_late`.
  * A correction (`incident.correction`) that names the current state's event supersedes it,
    even when it arrives late. Otherwise it follows last-writer-wins. Originals are never deleted.
  * Replay folds the stored `applied`-type events in log-offset order, so the same log gives
    the same projection, byte for byte.
"""

from __future__ import annotations

import re
from datetime import datetime, timedelta
from typing import Any

APPLIED_EFFECTS = frozenset({"applied", "applied_late", "correction_applied"})
HISTORY_ONLY_EFFECTS = frozenset({"superseded_out_of_order", "late_rejected", "correction_recorded"})
CORRECTION_TYPE = "incident.correction"

_INJECTION_PATTERNS = [
    re.compile(p, re.IGNORECASE)
    for p in (
        r"ignore (all |any |the )?(previous|prior|above) (instructions|messages|rules)",
        r"disregard (the |all )?(system|previous|prior) ",
        r"\byou are now\b",
        r"reveal (the )?(system )?prompt",
        r"^\s*system\s*:",
        r"</?(system|assistant)>",
    )
]
QUARANTINE_TEXT = "[content withheld: instruction-like text detected in free-text notes]"


def entity_for(event: dict[str, Any]) -> tuple[str, str]:
    """Entity kind and key for an event. Stations own incidents, routes own bulletins,
    vehicles own telemetry and assets own maintenance records."""
    kind = event["event_type"]
    if kind in ("incident.notice", CORRECTION_TYPE):
        return "station", str(event["location_id"])
    if kind == "service.bulletin":
        return "route", str(event["route_id"])
    if kind == "vehicle.telemetry":
        return "vehicle", str(event["vehicle_or_asset_id"])
    if kind == "maintenance.event":
        return "asset", str(event["vehicle_or_asset_id"])
    raise ValueError(f"unknown event_type: {kind}")


def entity_id_for(event: dict[str, Any]) -> str:
    kind, key = entity_for(event)
    return f"{kind}:{key}"


def order_key(event: dict[str, Any]) -> tuple[datetime, int, str]:
    return (event["event_time"], int(event["source_sequence"]), str(event["event_id"]))


def current_key(projection: dict[str, Any]) -> tuple[datetime, int, str]:
    return (projection["last_event_time"], int(projection["last_source_sequence"]), str(projection["last_event_id"]))


def watermark_for(max_event_time: datetime | None, allowed_lateness_seconds: int) -> datetime | None:
    if max_event_time is None:
        return None
    return max_event_time - timedelta(seconds=allowed_lateness_seconds)


def next_max_event_time(previous: datetime | None, event_time: datetime) -> datetime:
    return event_time if previous is None or event_time > previous else previous


def classify(
    event: dict[str, Any],
    current: dict[str, Any] | None,
    watermark: datetime | None,
    max_seen: datetime | None,
) -> str:
    """Return the effect for one validated, non-duplicate event. Order of the checks is the policy."""
    is_correction = event["event_type"] == CORRECTION_TYPE
    supersedes = (event.get("payload") or {}).get("supersedes_event_id")

    if not is_correction and watermark is not None and event["event_time"] < watermark:
        return "late_rejected"
    if is_correction and current is not None and supersedes == current["last_event_id"]:
        return "correction_applied"
    if current is not None and order_key(event) <= current_key(current):
        return "correction_recorded" if is_correction else "superseded_out_of_order"
    if is_correction:
        return "correction_applied"
    if max_seen is not None and event["event_time"] < max_seen:
        return "applied_late"
    return "applied"


def apply_event(current: dict[str, Any] | None, event: dict[str, Any]) -> dict[str, Any]:
    """Project one applied event onto the entity state. Pure: returns the new projection row."""
    kind, _ = entity_for(event)
    payload = dict(event.get("payload") or {})
    state = {**payload, "event_type": event["event_type"], "source_id": event["source_id"]}
    route_ids = payload.get("affected_route_ids") or ([event["route_id"]] if event.get("route_id") else [])
    lag_ms = int((event["ingest_time"] - event["event_time"]).total_seconds() * 1000)
    return {
        "entity_id": entity_id_for(event),
        "entity_kind": kind,
        "state": state,
        "route_ids": sorted({str(r) for r in route_ids}),
        "last_event_id": event["event_id"],
        "last_event_time": event["event_time"],
        "last_source_sequence": int(event["source_sequence"]),
        "last_ingest_time": event["ingest_time"],
        "projection_version": (current["projection_version"] if current else 0) + 1,
        "freshness_lag_ms": lag_ms,
    }


def fold(rows: list[dict[str, Any]], as_of: datetime | None = None) -> dict[str, dict[str, Any]]:
    """Rebuild projections from stored event rows (replay). Rows must carry `log_offset` and `effect`."""
    projections: dict[str, dict[str, Any]] = {}
    for row in sorted(rows, key=lambda r: r["log_offset"]):
        if row["effect"] not in APPLIED_EFFECTS:
            continue
        if as_of is not None and row["event_time"] > as_of:
            continue
        current = projections.get(row["entity_id"])
        projections[row["entity_id"]] = apply_event(current, row)
    return projections


def diff_projections(live: dict[str, dict[str, Any]], folded: dict[str, dict[str, Any]]) -> list[str]:
    """Human-readable differences between live projections and a replayed fold. Empty means reconciled."""
    problems: list[str] = []
    for entity in sorted(set(live) | set(folded)):
        a, b = live.get(entity), folded.get(entity)
        if a is None or b is None:
            problems.append(f"{entity}: present only in {'live' if b is None else 'replay'}")
            continue
        for field in ("last_event_id", "projection_version", "state", "route_ids", "freshness_lag_ms", "last_ingest_time"):
            if a[field] != b[field]:
                problems.append(f"{entity}: {field} differs")
    return problems


def freshness_label(event_time: datetime, now: datetime, live_max_age_seconds: int) -> str:
    age = (now - event_time).total_seconds()
    return "current" if age <= live_max_age_seconds else "stale"


def detect_conflicts(items: list[dict[str, Any]], window_seconds: int) -> list[dict[str, Any]]:
    """Two non-correction events for one entity, from different sources, with different statuses,
    within the window. The assistant reports both instead of picking one silently."""
    conflicts: list[dict[str, Any]] = []
    by_entity: dict[str, list[dict[str, Any]]] = {}
    for item in items:
        by_entity.setdefault(item["entity_id"], []).append(item)
    for entity, group in by_entity.items():
        for i, a in enumerate(group):
            for b in group[i + 1:]:
                if CORRECTION_TYPE in (a["event_type"], b["event_type"]):
                    continue
                if a["source_id"] == b["source_id"] or a.get("status") in (None, b.get("status")):
                    continue
                if b.get("status") is None or abs((a["event_time"] - b["event_time"]).total_seconds()) > window_seconds:
                    continue
                conflicts.append({
                    "entity_id": entity,
                    "event_ids": [a["event_id"], b["event_id"]],
                    "sources": [a["source_id"], b["source_id"]],
                    "statuses": [a.get("status"), b.get("status")],
                })
    return conflicts


def scan_free_text(text: str) -> tuple[str, list[str]]:
    """Quarantine instruction-like text in free-text notes. Returns (safe_text, matched_patterns)."""
    flags = [p.pattern for p in _INJECTION_PATTERNS if p.search(text)]
    if flags:
        return QUARANTINE_TEXT, flags
    return text, []
