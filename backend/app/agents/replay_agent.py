"""Replay agent. Three operator actions, all safe to repeat:

  reset_checkpoint  move a consumer back (or forward) to an offset. Re-processing is idempotent:
                    events already stored are detected as duplicates and change nothing.
  reconcile         fold the stored events and compare with the live projection table.
  rebuild           replace the live projection table with the fold (use after a code change)."""

from __future__ import annotations

from typing import Any

from app.streaming import rules, store


def reset_checkpoint(conn, consumer: str, offset: int) -> dict[str, Any]:
    if consumer not in ("projector", "indexer"):
        raise ValueError("consumer must be 'projector' or 'indexer'")
    before = store.get_checkpoint(conn, consumer, for_update=True)
    store.set_checkpoint(conn, consumer, offset, before["max_event_time"] if consumer == "projector" else None)
    return {"consumer": consumer, "from_offset": before["last_offset"], "to_offset": offset}


def _event_rows(conn) -> list[dict[str, Any]]:
    return conn.execute("SELECT * FROM stream.events ORDER BY log_offset").fetchall()


def _live(conn) -> dict[str, dict[str, Any]]:
    rows = conn.execute("SELECT * FROM stream.projections").fetchall()
    return {r["entity_id"]: dict(r) for r in rows}


def reconcile(conn) -> dict[str, Any]:
    live = _live(conn)
    folded = rules.fold(_event_rows(conn))
    problems = rules.diff_projections(live, folded)
    return {"reconciled": not problems, "live_entities": len(live), "replayed_entities": len(folded),
            "events_replayed": conn.execute("SELECT count(*) AS n FROM stream.events WHERE effect = ANY(%s)",
                                            (list(rules.APPLIED_EFFECTS),)).fetchone()["n"],
            "differences": problems[:50]}


def rebuild(conn) -> dict[str, Any]:
    folded = rules.fold(_event_rows(conn))
    conn.execute("DELETE FROM stream.projections")
    from psycopg.types.json import Jsonb

    for p in folded.values():
        conn.execute(
            """INSERT INTO stream.projections (entity_id, entity_kind, state, route_ids, last_event_id,
                 last_event_time, last_source_sequence, last_ingest_time, projection_version, freshness_lag_ms)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)""",
            (p["entity_id"], p["entity_kind"], Jsonb(p["state"]), p["route_ids"], p["last_event_id"],
             p["last_event_time"], p["last_source_sequence"], p["last_ingest_time"], p["projection_version"],
             p["freshness_lag_ms"]),
        )
    return {"rebuilt_entities": len(folded)}
