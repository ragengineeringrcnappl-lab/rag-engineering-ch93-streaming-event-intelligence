"""Projection agent. Classifies a new event (applied, late, superseded, correction, late_rejected),
stores it in the event history, and updates the current-state projection in the same transaction
as the consumer checkpoint. Rules live in app/streaming/rules.py."""

from __future__ import annotations

from typing import Any

from psycopg.types.json import Jsonb

from app.streaming import rules


def project(conn, event: dict[str, Any], log_row: dict[str, Any], watermark, max_seen) -> str:
    entity_id = rules.entity_id_for(event)
    current = conn.execute(
        "SELECT * FROM stream.projections WHERE entity_id = %s FOR UPDATE", (entity_id,)
    ).fetchone()
    effect = rules.classify(event, current, watermark, max_seen)

    conn.execute(
        """INSERT INTO stream.events
           (event_id, event_type, vehicle_or_asset_id, route_id, location_id, event_time, ingest_time,
            source_id, source_sequence, schema_version, payload, correlation_id, entity_id,
            content_sha256, log_offset, effect)
           VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)""",
        (
            event["event_id"], event["event_type"], event["vehicle_or_asset_id"], event["route_id"],
            event["location_id"], event["event_time"], log_row["received_at"], event["source_id"],
            event["source_sequence"], event["schema_version"], Jsonb(event["payload"]),
            event["correlation_id"], entity_id, log_row["raw_sha256"], log_row["log_offset"], effect,
        ),
    )
    if event["event_type"] == rules.CORRECTION_TYPE:
        target = (event["payload"] or {}).get("supersedes_event_id")
        if target:
            conn.execute(
                "INSERT INTO stream.corrections (correction_event_id, supersedes_event_id) VALUES (%s, %s)",
                (event["event_id"], target),
            )

    if effect in rules.APPLIED_EFFECTS:
        event_row = {**event, "ingest_time": log_row["received_at"]}
        new = rules.apply_event(_as_dict(current), event_row)
        conn.execute(
            """INSERT INTO stream.projections
               (entity_id, entity_kind, state, route_ids, last_event_id, last_event_time,
                last_source_sequence, last_ingest_time, projection_version, freshness_lag_ms, updated_at)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, now())
               ON CONFLICT (entity_id) DO UPDATE SET
                 entity_kind = EXCLUDED.entity_kind, state = EXCLUDED.state, route_ids = EXCLUDED.route_ids,
                 last_event_id = EXCLUDED.last_event_id, last_event_time = EXCLUDED.last_event_time,
                 last_source_sequence = EXCLUDED.last_source_sequence,
                 last_ingest_time = EXCLUDED.last_ingest_time,
                 projection_version = EXCLUDED.projection_version,
                 freshness_lag_ms = EXCLUDED.freshness_lag_ms, updated_at = now()""",
            (
                new["entity_id"], new["entity_kind"], Jsonb(new["state"]), new["route_ids"],
                new["last_event_id"], new["last_event_time"], new["last_source_sequence"],
                new["last_ingest_time"], new["projection_version"], new["freshness_lag_ms"],
            ),
        )
    return effect


def _as_dict(row) -> dict[str, Any] | None:
    if row is None:
        return None
    return dict(row)

