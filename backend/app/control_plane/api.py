"""Control service (port 8104 on the host). Owns identity, the event-type registry, stream configuration,
dead-letter and gate-decision evidence, consumer checkpoints, replay and reconciliation.

It never touches events directly except through the replay agent. Swagger: http://localhost:8104/docs
"""

from __future__ import annotations

import hashlib
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Literal

from fastapi import Depends, FastAPI, Header, HTTPException, Query
from pydantic import BaseModel, Field
from psycopg.types.json import Jsonb
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from app.agents import replay_agent
from app.config import load_settings
from app.feature_flags import load_flags
from app.models import ALL_EVENT_TYPES, SCHEMA_VERSION, TRUSTED_EVENT_TYPES, TransitEvent
from app.security.tokens import issue_token
from app.streaming import store
from app.streaming.auth import bearer, require_operator
from app.streaming.processor import healthy as processor_healthy

TAGS = [
    {"name": "auth", "description": "Exchange a principal's secret for a short-lived signed token."},
    {"name": "schemas", "description": "Event contract registry: event types, schema versions, trusted types."},
    {"name": "principals", "description": "Producers and operators. Revocation takes effect on the next request."},
    {"name": "config", "description": "Stream policy: allowed lateness, live freshness window, index lag threshold."},
    {"name": "monitoring", "description": "Consumer checkpoints, lag, processor heartbeat, dead letters and gate decisions."},
    {"name": "operations", "description": "Replay from a checkpoint, reconcile projections with the event history, rebuild."},
    {"name": "health", "description": "Liveness."},
]

ERR_401 = {"description": "Missing, invalid, expired or revoked token"}
ERR_403 = {"description": "Authenticated, but the principal lacks the role or the action is not allowed"}


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = load_settings()
    pool = ConnectionPool(settings.database_url, min_size=1, max_size=8, open=True, timeout=30,
                          kwargs={"row_factory": dict_row})
    app.state.settings = settings
    app.state.pool = pool
    app.state.flags = load_flags()
    yield
    pool.close()


app = FastAPI(
    title="Transit Event Intelligence - Control",
    version="1.0.0",
    summary="Identity, event contract registry, stream policy, replay and reconciliation (Chapter 93).",
    description=(
        "Controls who may publish which event types, how late events are treated, and how the projection is "
        "replayed and reconciled. The data service enforces the producer rules at publish time, and the processor "
        "re-checks them when it reads the log."
    ),
    openapi_tags=TAGS,
    lifespan=lifespan,
)


class TokenRequest(BaseModel):
    principal_id: str = Field(min_length=3, max_length=64, examples=["vehicle-gateway"])
    secret: str = Field(min_length=8, max_length=128, description="Demo secret from fixtures/principals.json")


class TokenResponse(BaseModel):
    access_token: str
    token_type: Literal["bearer"] = "bearer"
    expires_in_seconds: int
    principal_id: str
    kind: str
    allowed_event_types: list[str]


class RevokeRequest(BaseModel):
    reason: str = Field(min_length=3, max_length=200)


class ConfigUpdate(BaseModel):
    value: int | bool = Field(description="New value. Integers for seconds and thresholds, booleans for switches.")


class ReplayRequest(BaseModel):
    consumer: Literal["projector", "indexer"]
    offset: int = Field(ge=0, description="Log offset to resume from. 0 replays everything.")


def get_operator(authorization: str | None = Header(default=None)) -> dict:
    token = bearer(authorization)
    with app.state.pool.connection() as conn:
        return require_operator(conn, token, app.state.settings.stream_signing_key)


@app.get("/health", tags=["health"], summary="Liveness")
def health() -> dict:
    return {"status": "ok", "service": "control"}


@app.post("/v1/auth/token", tags=["auth"], response_model=TokenResponse, summary="Exchange a principal secret for a signed token",
          responses={401: {"description": "Unknown principal, wrong secret, or revoked principal"}})
def issue(body: TokenRequest) -> TokenResponse:
    with app.state.pool.connection() as conn:
        principal = store.load_principal(conn, body.principal_id)
    if principal is None or principal["status"] != "active":
        raise HTTPException(status_code=401, detail="unknown or revoked principal")
    if hashlib.sha256(body.secret.encode()).hexdigest() != principal["secret_sha256"]:
        raise HTTPException(status_code=401, detail="wrong secret")
    settings = app.state.settings
    token = issue_token({"sub": principal["principal_id"], "kind": principal["kind"]},
                        settings.stream_signing_key, settings.token_ttl_seconds)
    return TokenResponse(access_token=token, expires_in_seconds=settings.token_ttl_seconds,
                         principal_id=principal["principal_id"], kind=principal["kind"],
                         allowed_event_types=list(principal["allowed_event_types"] or []))


@app.get("/v1/schemas", tags=["schemas"], summary="Event contract registry (schema 1.0 and its JSON Schema)")
def schemas() -> dict:
    return {
        "schema_version": SCHEMA_VERSION,
        "contract": "TransitEvent",
        "event_types": list(ALL_EVENT_TYPES),
        "trusted_event_types": list(TRUSTED_EVENT_TYPES),
        "json_schema": TransitEvent.model_json_schema(),
    }


@app.get("/v1/principals", tags=["principals"], summary="List producers and operators (operator only)",
         responses={401: ERR_401, 403: ERR_403})
def principals(_op: dict = Depends(get_operator)) -> list[dict]:
    with app.state.pool.connection() as conn:
        rows = conn.execute("SELECT principal_id, kind, allowed_event_types, status, revoked_reason FROM control.principals "
                            "ORDER BY principal_id").fetchall()
    return rows


@app.post("/v1/principals/{principal_id}/revoke", tags=["principals"], summary="Revoke a principal (operator only)",
          responses={401: ERR_401, 403: ERR_403, 404: {"description": "Unknown principal"}})
def revoke(principal_id: str, body: RevokeRequest, _op: dict = Depends(get_operator)) -> dict:
    with app.state.pool.connection() as conn:
        row = conn.execute(
            "UPDATE control.principals SET status = 'revoked', revoked_reason = %s WHERE principal_id = %s "
            "RETURNING principal_id, status, revoked_reason", (body.reason, principal_id)).fetchone()
    if row is None:
        raise HTTPException(status_code=404, detail="unknown principal")
    return row


@app.post("/v1/principals/{principal_id}/reinstate", tags=["principals"], summary="Reinstate a revoked principal (operator only)",
          responses={401: ERR_401, 403: ERR_403, 404: {"description": "Unknown principal"}})
def reinstate(principal_id: str, _op: dict = Depends(get_operator)) -> dict:
    with app.state.pool.connection() as conn:
        row = conn.execute(
            "UPDATE control.principals SET status = 'active', revoked_reason = NULL WHERE principal_id = %s "
            "RETURNING principal_id, status", (principal_id,)).fetchone()
    if row is None:
        raise HTTPException(status_code=404, detail="unknown principal")
    return row


@app.get("/v1/config", tags=["config"], summary="Current stream policy values")
def get_config() -> dict:
    with app.state.pool.connection() as conn:
        return store.get_config(conn)


@app.put("/v1/config/{key}", tags=["config"], summary="Change one stream policy value (operator only)",
         responses={401: ERR_401, 403: ERR_403, 404: {"description": "Unknown key"}})
def put_config(key: str, body: ConfigUpdate, op: dict = Depends(get_operator)) -> dict:
    allowed = {"allowed_lateness_seconds", "live_max_age_seconds", "conflict_window_seconds", "index_max_lag_events", "indexer_enabled"}
    if key not in allowed:
        raise HTTPException(status_code=404, detail=f"unknown config key; allowed: {sorted(allowed)}")
    if key == "indexer_enabled" and not isinstance(body.value, bool):
        raise HTTPException(status_code=422, detail="indexer_enabled takes a boolean")
    with app.state.pool.connection() as conn:
        conn.execute("UPDATE control.stream_config SET value = %s, updated_by = %s, updated_at = now() WHERE key = %s",
                     (Jsonb(body.value), op["principal_id"], key))
    return {"key": key, "value": body.value, "updated_by": op["principal_id"]}


@app.get("/v1/consumers", tags=["monitoring"], summary="Log head, consumer checkpoints, lag and processor health")
def consumers() -> dict:
    with app.state.pool.connection() as conn:
        head = store.log_head(conn)
        ckpts = {r["consumer"]: dict(r) for r in conn.execute("SELECT * FROM stream.consumer_checkpoints").fetchall()}
        pending_index = conn.execute(
            "SELECT count(*) AS n FROM stream.events WHERE log_offset > %s", (ckpts["indexer"]["last_offset"],)).fetchone()["n"]
        outcomes = {r["outcome"]: r["n"] for r in conn.execute(
            "SELECT outcome, count(*) AS n FROM stream.processing_outcomes GROUP BY outcome").fetchall()}
    for c in ckpts.values():
        c["updated_at"] = c["updated_at"].isoformat()
        c["max_event_time"] = c["max_event_time"].isoformat() if c["max_event_time"] else None
    return {
        "log_head": head,
        "consumers": ckpts,
        "projector_backlog_entries": head - ckpts["projector"]["last_offset"],
        "indexer_pending_events": pending_index,
        "processor_healthy": processor_healthy(app.state.settings.database_url),
        "outcomes": outcomes,
    }


@app.get("/v1/dead-letters", tags=["monitoring"], summary="Dead-lettered log entries with reason codes (operator only)",
         responses={401: ERR_401, 403: ERR_403})
def dead_letters(limit: int = Query(default=50, ge=1, le=500), _op: dict = Depends(get_operator)) -> list[dict]:
    with app.state.pool.connection() as conn:
        rows = conn.execute("SELECT id, log_offset, producer_id, event_id, reason_code, detail, created_at, raw "
                            "FROM stream.dead_letters ORDER BY id DESC LIMIT %s", (limit,)).fetchall()
    for r in rows:
        r["created_at"] = r["created_at"].isoformat()
    return rows


@app.get("/v1/gate-decisions", tags=["monitoring"], summary="Producer gate decisions, allowed and denied (operator only)",
         responses={401: ERR_401, 403: ERR_403})
def gate_decisions(limit: int = Query(default=50, ge=1, le=500), _op: dict = Depends(get_operator)) -> list[dict]:
    with app.state.pool.connection() as conn:
        rows = conn.execute("SELECT * FROM audit.gate_decisions ORDER BY id DESC LIMIT %s", (limit,)).fetchall()
    for r in rows:
        r["decided_at"] = r["decided_at"].isoformat()
    return rows


@app.post("/v1/replays", tags=["operations"], summary="Move a consumer checkpoint to an offset (operator only)",
          description="Replay is idempotent: events already stored are recognised as duplicates and change nothing.",
          responses={401: ERR_401, 403: ERR_403, 422: {"description": "Unknown consumer"}})
def replay(body: ReplayRequest, _op: dict = Depends(get_operator)) -> dict:
    with app.state.pool.connection() as conn:
        with conn.transaction():
            return replay_agent.reset_checkpoint(conn, body.consumer, body.offset)


@app.post("/v1/reconcile", tags=["operations"], summary="Fold stored events and compare with the live projection (operator only)",
          responses={401: ERR_401, 403: ERR_403})
def reconcile(_op: dict = Depends(get_operator)) -> dict:
    with app.state.pool.connection() as conn:
        return replay_agent.reconcile(conn)


@app.post("/v1/projections/rebuild", tags=["operations"], summary="Replace the live projection with the replayed fold (operator only)",
          responses={401: ERR_401, 403: ERR_403})
def rebuild(_op: dict = Depends(get_operator)) -> dict:
    with app.state.pool.connection() as conn:
        with conn.transaction():
            result = replay_agent.rebuild(conn)
        result["reconciliation"] = replay_agent.reconcile(conn)
    return result


@app.get("/v1/time", tags=["health"], summary="Server clock (UTC) for clients that build event times")
def server_time() -> dict:
    return {"now": datetime.now(timezone.utc).isoformat()}
