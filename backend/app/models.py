"""Typed contracts for the transit event platform.

TransitEvent and ProjectionRecord follow the PRD (Chapter 93, section 6). Extra
operational fields (effect, freshness labels, citations) are documented in ADR-001.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

EventType = Literal[
    "vehicle.telemetry",
    "incident.notice",
    "incident.correction",
    "maintenance.event",
    "service.bulletin",
]
TRUSTED_EVENT_TYPES = ("incident.notice", "incident.correction", "service.bulletin")
ALL_EVENT_TYPES = ("vehicle.telemetry", "incident.notice", "incident.correction", "maintenance.event", "service.bulletin")
SCHEMA_VERSION = "1.0"


class TransitEvent(BaseModel):
    """Event contract. Producers send it; the platform validates it in the processor."""

    model_config = ConfigDict(extra="forbid")

    event_id: str = Field(min_length=3, max_length=64, pattern=r"^[A-Za-z0-9_.:-]+$", examples=["evt-inc-000123"])
    event_type: EventType
    vehicle_or_asset_id: str = Field(min_length=1, max_length=64, examples=["veh-4417"])
    route_id: str = Field(min_length=1, max_length=16, examples=["R12"])
    location_id: str = Field(max_length=64, examples=["stn-central"])
    event_time: datetime = Field(description="When the event happened, timezone-aware (producer clock).")
    ingest_time: datetime | None = Field(default=None, description="Set by the platform on receipt; producer values are ignored.")
    source_id: str = Field(min_length=3, max_length=64, examples=["ops-control-center"])
    source_sequence: int = Field(ge=0, description="Monotonic per source. Idempotency key with source_id.")
    schema_version: Literal["1.0"]
    payload: dict[str, Any] = Field(default_factory=dict)
    correlation_id: str = Field(min_length=3, max_length=64)


class ProducerEventIn(BaseModel):
    """What a producer sends to POST /v1/events. Fields are typed loosely on purpose: a malformed
    event is accepted onto the log and dead-lettered by the processor with a reason code, so the
    producer always gets a traceable answer for what it sent."""

    model_config = ConfigDict(extra="allow", json_schema_extra={"example": {
        "event_id": "evt-inc-000123", "event_type": "incident.notice", "vehicle_or_asset_id": "stn-central",
        "route_id": "R12", "location_id": "stn-central", "event_time": "2026-12-26T08:42:00+00:00",
        "source_id": "ops-control-center", "source_sequence": 101, "schema_version": "1.0",
        "payload": {"status": "closed", "summary": "Platform 2 closed for signal repair.", "affected_route_ids": ["R12", "R7"]},
        "correlation_id": "corr-0001"}})

    event_id: Any = None
    event_type: Any = None
    vehicle_or_asset_id: Any = None
    route_id: Any = None
    location_id: Any = None
    event_time: Any = None
    source_id: Any = None
    source_sequence: Any = None
    schema_version: Any = None
    payload: Any = None
    correlation_id: Any = None


class ProjectionRecord(BaseModel):
    entity_id: str
    entity_kind: str
    state: dict[str, Any]
    route_ids: list[str]
    last_event_id: str
    last_event_time: datetime
    last_source_sequence: int
    last_ingest_time: datetime
    projection_version: int
    freshness_lag_ms: int
    age_ms: int | None = Field(default=None, description="Now minus last_event_time at query time.")
    freshness: Literal["current", "stale", "historical"] | None = None


class Citation(BaseModel):
    n: int
    source_kind: Literal["projection", "event", "reference"]
    source_id: str
    title: str
    excerpt: str
    event_time: datetime | None = None
    ingest_time: datetime | None = None
    source_version: str
    freshness: Literal["current", "stale", "historical", "reference"]
    age_ms: int | None = None
    superseded: bool = False
    injection_flags: list[str] = Field(default_factory=list)


class FreshnessSummary(BaseModel):
    now: datetime
    mode_used: Literal["now", "as_of"]
    as_of: datetime | None = None
    newest_projection_age_ms: int | None = None
    index_pending_events: int
    index_status: Literal["ok", "lagging", "excluded", "not_used"]
    partial_result: bool
    warnings: list[str] = Field(default_factory=list)


class QueryRequest(BaseModel):
    question: str = Field(min_length=3, max_length=500, examples=["Which routes are affected by the Central station closure right now?"])
    mode: Literal["auto", "now", "as_of"] = Field(default="auto", description="auto routes by wording: 'now' vs a clock time.")
    as_of: datetime | None = Field(default=None, description="Point in time for as_of mode. Defaults to today at the time in the question.")
    route_id: str | None = Field(default=None, max_length=16)
    top_k: int = Field(default=4, ge=1, le=10)


class QueryResponse(BaseModel):
    request_id: str
    question: str
    answer: str | None
    answer_source: str
    citations: list[Citation]
    affected_routes: list[str]
    live_state: list[ProjectionRecord]
    considered: list[str] = Field(default_factory=list, description="Titles of every passage offered to the generator, before the citation check.")
    freshness: FreshnessSummary
    model_id: str
    latency_ms: float
