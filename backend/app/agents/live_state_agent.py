"""Live state agent. Reads the current-state projection (now) or folds the history to a point in time (as_of).
Every row carries its age and a freshness label so a stale state is never presented as current."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from app.streaming import rules


def live_projections(conn, now: datetime, live_max_age_seconds: int, route_id: str | None, limit: int = 8) -> list[dict[str, Any]]:
    if route_id:
        rows = conn.execute(
            "SELECT * FROM stream.projections WHERE %s = ANY(route_ids) OR entity_id = %s ORDER BY last_event_time DESC LIMIT %s",
            (route_id, f"route:{route_id}", limit),
        ).fetchall()
    else:
        rows = conn.execute("SELECT * FROM stream.projections ORDER BY last_event_time DESC LIMIT %s", (limit,)).fetchall()
    out = []
    for r in rows:
        item = dict(r)
        item["age_ms"] = int((now - item["last_event_time"]).total_seconds() * 1000)
        item["freshness"] = rules.freshness_label(item["last_event_time"], now, live_max_age_seconds)
        out.append(item)
    return out


def state_as_of(conn, as_of: datetime, now: datetime, live_max_age_seconds: int, route_id: str | None, limit: int = 8) -> list[dict[str, Any]]:
    rows = conn.execute(
        "SELECT * FROM stream.events WHERE event_time <= %s AND effect = ANY(%s) ORDER BY log_offset",
        (as_of, list(rules.APPLIED_EFFECTS)),
    ).fetchall()
    folded = rules.fold([dict(r) for r in rows], as_of=as_of)
    items = []
    for proj in folded.values():
        if route_id and route_id not in proj["route_ids"] and proj["entity_id"] != f"route:{route_id}":
            continue
        item = dict(proj)
        item["age_ms"] = int((as_of - proj["last_event_time"]).total_seconds() * 1000)
        item["freshness"] = "historical"
        items.append(item)
    items.sort(key=lambda i: i["last_event_time"], reverse=True)
    return items[:limit]
