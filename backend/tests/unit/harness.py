"""In-memory stream harness for unit tests. It wires the real pure functions in the same order as the
LangGraph event workflow (validate -> authorize -> dedup -> project) and keeps the log, history,
projection and dead letters in dictionaries. The live tests run the same acceptance cases against
Postgres through the real processor, so the two layers check each other."""

from __future__ import annotations

import copy
from datetime import datetime, timedelta, timezone
from typing import Any

from app.agents.dedup_agent import dedup_node_result
from app.agents.producer_auth_agent import authorize_event_type
from app.agents.schema_validation_agent import validate_raw
from app.streaming import rules
from app.streaming.store import raw_hash

NOW = datetime(2026, 12, 26, 9, 0, tzinfo=timezone.utc)


class MemoryStream:
    def __init__(self, principals: dict[str, dict[str, Any]], lateness_seconds: int = 300,
                 live_max_age_seconds: int = 900, index_max_lag_events: int = 50):
        self.principals = principals
        self.lateness = lateness_seconds
        self.live_max_age = live_max_age_seconds
        self.index_max_lag = index_max_lag_events
        self.log: list[dict[str, Any]] = []
        self.checkpoint = 0
        self.max_seen: datetime | None = None
        self.events: dict[str, dict[str, Any]] = {}
        self.by_source_seq: dict[tuple[str, int], str] = {}
        self.projections: dict[str, dict[str, Any]] = {}
        self.dead_letters: list[dict[str, Any]] = []
        self.outcomes: list[str] = []
        self.clock = NOW

    # --- producer gate -------------------------------------------------------
    def publish(self, producer_id: str, raw: dict[str, Any]) -> int:
        self.clock = self.clock + timedelta(milliseconds=1)
        row = {"log_offset": len(self.log) + 1, "producer_id": producer_id, "raw": copy.deepcopy(raw),
               "raw_sha256": raw_hash(raw), "received_at": self.clock}
        self.log.append(row)
        return row["log_offset"]

    # --- processor (mirrors app/workflows/event_graph.py) ---------------------
    def process(self) -> None:
        while self.checkpoint < len(self.log):
            row = self.log[self.checkpoint]
            self.checkpoint = row["log_offset"]
            self._process_row(row)

    def _dead(self, row: dict[str, Any], reason: str, detail: str) -> None:
        raw = row["raw"]
        self.dead_letters.append({"log_offset": row["log_offset"], "reason_code": reason, "detail": detail,
                                  "event_id": raw.get("event_id") if isinstance(raw, dict) else None})
        self.outcomes.append("dead_lettered")

    def _process_row(self, row: dict[str, Any]) -> None:
        event, reason, detail = validate_raw(row["raw"], row["received_at"])
        if event is None:
            return self._dead(row, reason, detail)
        event_dict = event.model_dump()
        principal = self.principals.get(row["producer_id"])
        if not authorize_event_type(principal, event_dict["event_type"]):
            return self._dead(row, "NOT_AUTHORIZED_EVENT_TYPE", detail="processor re-check")
        verdict, vdetail = self._dedup(event_dict, row)
        result = dedup_node_result(verdict, vdetail)
        if result["outcome"] == "dead_lettered":
            return self._dead(row, result["reason_code"], vdetail)
        if result["outcome"] == "duplicate":
            return self.outcomes.append("duplicate")
        watermark = rules.watermark_for(self.max_seen, self.lateness)
        current = self.projections.get(rules.entity_id_for(event_dict))
        effect = rules.classify(event_dict, current, watermark, self.max_seen)
        self._store(event_dict, row, effect)
        if effect in rules.APPLIED_EFFECTS:
            ev = {**event_dict, "ingest_time": row["received_at"]}
            self.projections[rules.entity_id_for(event_dict)] = rules.apply_event(current, ev)
        self.max_seen = rules.next_max_event_time(self.max_seen, event_dict["event_time"])
        self.outcomes.append("stored")

    def _dedup(self, event: dict[str, Any], row: dict[str, Any]) -> tuple[str, str]:
        stored = self.events.get(event["event_id"])
        if stored is not None:
            if stored["content_sha256"] == row["raw_sha256"]:
                return "duplicate", "identical"
            return "conflict", "same event_id, different content"
        other = self.by_source_seq.get((event["source_id"], event["source_sequence"]))
        if other is not None:
            return "sequence_reused", f"sequence used by {other}"
        return "new", "ok"

    def _store(self, event: dict[str, Any], row: dict[str, Any], effect: str) -> None:
        self.events[event["event_id"]] = {**event, "effect": effect, "content_sha256": row["raw_sha256"],
                                          "log_offset": row["log_offset"], "ingest_time": row["received_at"],
                                          "entity_id": rules.entity_id_for(event)}
        self.by_source_seq[(event["source_id"], event["source_sequence"])] = event["event_id"]
        if event["event_type"] == rules.CORRECTION_TYPE:
            target = (event["payload"] or {}).get("supersedes_event_id")
            if target and target in self.events:
                self.events[target]["superseded_by"] = event["event_id"]

    def history(self) -> list[dict[str, Any]]:
        return sorted(self.events.values(), key=lambda e: e["log_offset"])

    def replay(self) -> dict[str, dict[str, Any]]:
        return rules.fold(self.history())


def raw_event(event_id: str, event_type: str, source: str, seq: int, when: datetime, *, route: str = "R12",
              location: str = "stn-central", asset: str = "stn-central", payload: dict | None = None) -> dict[str, Any]:
    return {"event_id": event_id, "event_type": event_type, "vehicle_or_asset_id": asset, "route_id": route,
            "location_id": location, "event_time": when.isoformat(), "source_id": source, "source_sequence": seq,
            "schema_version": "1.0", "payload": payload or {}, "correlation_id": f"corr-{event_id}"}
