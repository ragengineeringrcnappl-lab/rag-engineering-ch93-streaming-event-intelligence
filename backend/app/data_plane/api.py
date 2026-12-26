"""Data service (port 8105 on the host). Two roles:

  * Producer gate: POST /v1/events authenticates a producer, checks source identity and event-type
    rights, applies backpressure, and appends the event to the durable log. It answers 202 once the
    event is on the log, before it is projected.
  * Query gateway: POST /v1/ask runs the LangGraph event-to-answer workflow with freshness labels.
    GET endpoints expose the live projection, the event history and service status.

Swagger: http://localhost:8105/docs
"""

from __future__ import annotations

import json
import os
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Any

from fastapi import FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import JSONResponse
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from app.agents import indexing_agent, live_state_agent, producer_auth_agent
from app.config import load_settings
from app.feature_flags import load_flags
from app.llm.answerer import build_answerer
from app.llm.embeddings import build_embedder
from app.models import Citation, FreshnessSummary, ProducerEventIn, ProjectionRecord, QueryRequest, QueryResponse
from app.runtime import Deps
from app.streaming import store
from app.streaming.auth import bearer, principal_from_token, require_operator
from app.streaming.processor import healthy as processor_healthy
from app.agents import reference_ingestion_agent
from app.workflows.query_graph import build_query_graph

TAGS = [
    {"name": "producers", "description": "Publish events. Authenticated by producer tokens; source and event type are checked at the gate."},
    {"name": "query", "description": "Ask 'what is happening now?' or 'what happened at HH:MM?' with freshness labels and citations."},
    {"name": "projections", "description": "Current-state projection per entity (station, route, vehicle, asset)."},
    {"name": "events", "description": "Validated event history, with processing effect, supersession and index status."},
    {"name": "status", "description": "Freshness, index lag, backlog and processor health."},
    {"name": "ingestion", "description": "Reference documents (route playbooks). Operator only."},
    {"name": "health", "description": "Liveness."},
]

ERR_401 = {"description": "Missing, invalid, expired or revoked token"}
ERR_403 = {"description": "Gate denied the publish. Body carries reason_code (SOURCE_MISMATCH, NOT_AUTHORIZED_EVENT_TYPE, ...)"}
ERR_429 = {"description": "Backpressure: the unprocessed backlog is above BACKLOG_LIMIT. Retry after Retry-After seconds."}
ERR_503 = {"description": "Log storage unavailable. Retry with backoff; the event was not accepted."}

DEFAULT_ROUTE_FIELDS = ("entity_id", "entity_kind", "state", "route_ids", "last_event_id", "last_event_time",
                        "last_source_sequence", "last_ingest_time", "projection_version", "freshness_lag_ms",
                        "age_ms", "freshness")


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = load_settings()
    flags = load_flags()
    pool = ConnectionPool(settings.database_url, min_size=1, max_size=10, open=True, timeout=30,
                          kwargs={"row_factory": dict_row})
    embedder = build_embedder(settings, flags)
    answerer = build_answerer(flags)
    deps = Deps(settings=settings, flags=flags, pool=pool, embedder=embedder, answerer=answerer,
                embedding_model_id=settings.embedding_model_id)
    app.state.deps = deps
    app.state.query_graph = build_query_graph(deps)
    if os.getenv("INGEST_REFERENCES_ON_START", "false").lower() in ("1", "true", "yes"):
        reference_ingestion_agent.ingest_references(pool, embedder, settings.reference_corpus_path, settings.embedding_model_id)
    yield
    pool.close()


app = FastAPI(
    title="Transit Event Intelligence - Data",
    version="1.0.0",
    summary="Producer gate, durable log append, live projection, event-time-aware RAG answers (Chapter 93).",
    description=(
        "Events are accepted onto a durable log and projected asynchronously by the processor. "
        "Answers say how old the evidence is, whether the search index is behind, and whether any evidence conflicts. "
        "Stale evidence is never presented as current."
    ),
    openapi_tags=TAGS,
    lifespan=lifespan,
)


def _deps(request: Request) -> Deps:
    return request.app.state.deps


def _producer(authorization: str | None, conn, settings) -> dict:
    """Verify the token signature and that the principal is active. Kind and rights are checked by the gate agent."""
    return principal_from_token(conn, bearer(authorization), settings.stream_signing_key)


@app.get("/health", tags=["health"], summary="Liveness")
def health() -> dict:
    return {"status": "ok", "service": "data"}


@app.post(
    "/v1/events",
    tags=["producers"],
    status_code=202,
    summary="Publish one transit event (producer token required)",
    responses={
        202: {"description": "Accepted onto the durable log. Projection and indexing happen asynchronously."},
        401: {"description": ERR_401["description"]},
        403: {"description": ERR_403["description"]},
        413: {"description": "Event larger than MAX_EVENT_BYTES"},
        429: {"description": ERR_429["description"]},
        503: {"description": ERR_503["description"]},
    },
)
def publish(body: ProducerEventIn, request: Request, authorization: str | None = Header(default=None)) -> JSONResponse:
    deps = _deps(request)
    raw = body.model_dump(exclude_unset=True)
    size = len(json.dumps(raw, default=str).encode("utf-8"))
    if size > deps.settings.max_event_bytes:
        raise HTTPException(status_code=413, detail=f"event is {size} bytes; limit is {deps.settings.max_event_bytes}")
    try:
        with deps.pool.connection() as conn:
            principal = _producer(authorization, conn, deps.settings)
            decision, reason = producer_auth_agent.authorize_publish(principal, raw)
            conn.execute("INSERT INTO audit.gate_decisions (principal_id, event_id, event_type, decision, reason_code) "
                         "VALUES (%s, %s, %s, %s, %s)",
                         (principal["principal_id"], str(raw.get("event_id", ""))[:64], str(raw.get("event_type", ""))[:64],
                          decision, reason))
            if decision == "deny":
                status = 401 if reason == "PRINCIPAL_REVOKED" else 403
                return JSONResponse(status_code=status, content={"accepted": False, "reason_code": reason,
                                                                 "detail": f"gate denied publish: {reason}"})
            if deps.flags["backpressure_enabled"]:
                backlog = store.log_head(conn) - store.get_checkpoint(conn, "projector")["last_offset"]
                if backlog > deps.settings.backlog_limit:
                    return JSONResponse(status_code=429, headers={"Retry-After": "5"},
                                        content={"accepted": False, "reason_code": "BACKPRESSURE",
                                                 "detail": f"backlog {backlog} exceeds {deps.settings.backlog_limit}"})
            row = store.append_log(conn, principal["principal_id"], raw)
    except HTTPException:
        raise
    except Exception as exc:  # noqa: BLE001 - the log is unavailable: tell the producer to retry
        return JSONResponse(status_code=503, headers={"Retry-After": "2"},
                            content={"accepted": False, "reason_code": "LOG_UNAVAILABLE", "detail": type(exc).__name__})
    return JSONResponse(status_code=202, content={
        "accepted": True, "status": "queued_for_processing", "log_offset": row["log_offset"],
        "event_id": raw.get("event_id"), "received_at": row["received_at"].isoformat(),
        "producer_id": principal["principal_id"]})


@app.post(
    "/v1/ask",
    tags=["query"],
    response_model=QueryResponse,
    summary="Ask about live or historical transit state (LangGraph workflow)",
    responses={200: {"description": "Answer (or an explicit withheld/no-evidence result) with freshness and citations"},
               422: {"description": "as_of mode without a usable time"}},
)
async def ask(body: QueryRequest, request: Request) -> QueryResponse:
    """Runs route -> live -> retrieve -> freshness -> generate -> verify. The response always states the
    evidence mode (now or as_of), the newest age, index lag, partial-result status and warnings."""
    deps = _deps(request)
    started = time.perf_counter()
    now = datetime.now(timezone.utc)
    try:
        state = await request.app.state.query_graph.ainvoke({
            "question": body.question, "mode": body.mode, "as_of_req": body.as_of, "route_req": body.route_id,
            "top_k": body.top_k, "now": now,
        })
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    built = state["built"]
    cited = [Citation(
        n=c["n"], source_kind=c["kind"], source_id=c["source_id"], title=c["title"],
        excerpt=c["content"][:280], event_time=c["event_time"], ingest_time=c["ingest_time"],
        source_version=c["source_version"], freshness=c["freshness"], age_ms=c["age_ms"],
        superseded=c["superseded"], injection_flags=c["injection_flags"]) for c in state.get("cited", [])]
    routes = {r for p in state["projections"] for r in p["route_ids"]}
    routes |= {r for p in state["projections"] if p["state"].get("affected_route_ids") for r in p["state"]["affected_route_ids"]}
    return QueryResponse(
        request_id=f"req-{int(now.timestamp() * 1000)}",
        question=body.question,
        answer=state.get("answer") or None,
        answer_source=state.get("answer_source", "none"),
        citations=cited,
        affected_routes=sorted(routes),
        live_state=[ProjectionRecord(**{k: p[k] for k in DEFAULT_ROUTE_FIELDS}) for p in state["projections"]],
        considered=[p["title"] for p in built["passages"]],
        freshness=FreshnessSummary(**built["freshness"]),
        model_id=deps.answerer.model_id,
        latency_ms=round((time.perf_counter() - started) * 1000, 2),
    )


@app.get("/v1/live/projections", tags=["projections"], summary="Current-state projection with freshness labels",
         response_model=list[ProjectionRecord])
def live_projections(route_id: str | None = Query(default=None, max_length=16),
                     limit: int = Query(default=50, ge=1, le=500)) -> list[dict[str, Any]]:
    deps = _deps_global()
    now = datetime.now(timezone.utc)
    with deps.pool.connection() as conn:
        cfg = store.get_config(conn)
        rows = live_state_agent.live_projections(conn, now, int(cfg["live_max_age_seconds"]), route_id, limit)
    return [{k: r[k] for k in DEFAULT_ROUTE_FIELDS} for r in rows]


@app.get("/v1/events", tags=["events"], summary="Validated event history, newest first")
def list_events(limit: int = Query(default=50, ge=1, le=500), route_id: str | None = Query(default=None, max_length=16)) -> list[dict]:
    deps = _deps_global()
    sql = ("SELECT e.event_id, e.event_type, e.route_id, e.location_id, e.event_time, e.ingest_time, e.source_id, "
           "e.source_sequence, e.effect, e.log_offset, e.payload, "
           "(c.correction_event_id IS NOT NULL) AS corrects_something, "
           "(SELECT correction_event_id FROM stream.corrections x WHERE x.supersedes_event_id = e.event_id LIMIT 1) AS superseded_by "
           "FROM stream.events e LEFT JOIN stream.corrections c ON c.correction_event_id = e.event_id")
    params: list[Any] = []
    if route_id:
        sql += " WHERE e.route_id = %s"
        params.append(route_id)
    sql += " ORDER BY e.log_offset DESC LIMIT %s"
    params.append(limit)
    with deps.pool.connection() as conn:
        rows = conn.execute(sql, params).fetchall()
    for r in rows:
        for key in ("event_time", "ingest_time"):
            r[key] = r[key].isoformat()
    return rows


@app.get("/v1/events/{event_id}", tags=["events"], summary="One event: effect, supersession, index status",
         responses={404: {"description": "Unknown event_id (it may still be on the log or dead-lettered)"}})
def get_event(event_id: str) -> dict:
    deps = _deps_global()
    with deps.pool.connection() as conn:
        row = conn.execute("SELECT * FROM stream.events WHERE event_id = %s", (event_id,)).fetchone()
        if row is None:
            dead = conn.execute("SELECT reason_code, detail FROM stream.dead_letters WHERE event_id = %s", (event_id,)).fetchone()
            if dead:
                return {"event_id": event_id, "status": "dead_lettered", **dead}
            raise HTTPException(status_code=404, detail="event not found")
        indexed = indexing_agent.indexed_at(conn, event_id)
        superseded = conn.execute("SELECT correction_event_id FROM stream.corrections WHERE supersedes_event_id = %s",
                                  (event_id,)).fetchone()
    out = dict(row)
    for key in ("event_time", "ingest_time", "projected_at"):
        out[key] = out[key].isoformat()
    out.update({"status": "projected", "indexed": indexed is not None,
                "indexed_at": indexed.isoformat() if indexed else None,
                "superseded_by": superseded["correction_event_id"] if superseded else None})
    return out


@app.get("/v1/status", tags=["status"], summary="Freshness, index lag, backlog and processor health")
def status() -> dict:
    deps = _deps_global()
    with deps.pool.connection() as conn:
        cfg = store.get_config(conn)
        head = store.log_head(conn)
        projector = store.get_checkpoint(conn, "projector")
        indexer = store.get_checkpoint(conn, "indexer")
        pending = conn.execute("SELECT count(*) AS n FROM stream.events WHERE log_offset > %s",
                               (indexer["last_offset"],)).fetchone()["n"]
        newest = conn.execute("SELECT max(last_event_time) AS t FROM stream.projections").fetchone()["t"]
    return {
        "log_head": head,
        "projector_checkpoint": projector["last_offset"],
        "projector_backlog_entries": head - projector["last_offset"],
        "indexer_checkpoint": indexer["last_offset"],
        "index_pending_events": pending,
        "watermark_event_time": projector["max_event_time"].isoformat() if projector["max_event_time"] else None,
        "newest_projection_event_time": newest.isoformat() if newest else None,
        "processor_healthy": processor_healthy(deps.settings.database_url),
        "config": cfg,
        "flags": deps.flags,
    }


@app.post("/v1/references/ingest", tags=["ingestion"], summary="Index reference playbooks (operator only)",
          responses={401: {"description": ERR_401["description"]}, 403: {"description": "Operator principal required"}})
def ingest_references(request: Request, authorization: str | None = Header(default=None)) -> dict:
    deps = _deps(request)
    with deps.pool.connection() as conn:
        require_operator(conn, bearer(authorization), deps.settings.stream_signing_key)
    return reference_ingestion_agent.ingest_references(
        deps.pool, deps.embedder, deps.settings.reference_corpus_path, deps.embedding_model_id)


def _deps_global() -> Deps:
    return app.state.deps
