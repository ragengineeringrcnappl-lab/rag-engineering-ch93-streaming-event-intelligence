"""LangGraph workflow for the event path (one log entry at a time):

    validate -> authorize -> dedup -> project

Each node delegates to one agent. A rejection at any node dead-letters the entry with a reason code
and ends the run. The graph runs inside the caller's transaction, so the consumer checkpoint and
the projection change commit together (replay-safe)."""

from __future__ import annotations

from datetime import datetime
from typing import Any, TypedDict

from langgraph.graph import END, StateGraph

from app.agents import dead_letter_agent, dedup_agent, producer_auth_agent, projection_agent, schema_validation_agent
from app.streaming import store


class EventState(TypedDict, total=False):
    conn: Any
    log_row: dict[str, Any]
    now: datetime
    watermark: datetime | None
    max_seen: datetime | None
    event: dict[str, Any]
    event_id: str | None
    verdict: str
    outcome: str
    reason_code: str | None
    detail: str
    effect: str | None


def _dead(state: EventState, reason: str, detail: str, event_id: str | None = None) -> dict[str, Any]:
    event_id = event_id if event_id is not None else state.get("event_id")
    result = dead_letter_agent.dead_letter(state["conn"], state["log_row"], reason, detail, event_id)
    return {"outcome": result["outcome"], "reason_code": reason, "detail": detail, "event_id": event_id}


def build_event_graph():
    def validate(state: EventState) -> dict[str, Any]:
        raw = state["log_row"]["raw"]
        event, reason, detail = schema_validation_agent.validate_raw(raw, state["now"])
        event_id = raw.get("event_id") if isinstance(raw, dict) and isinstance(raw.get("event_id"), str) else None
        if event is None:
            return _dead(state, reason, detail, event_id)
        return {"event": event.model_dump(), "event_id": event.event_id}

    def authorize(state: EventState) -> dict[str, Any]:
        principal = store.load_principal(state["conn"], state["log_row"]["producer_id"])
        event = state["event"]
        if not producer_auth_agent.authorize_event_type(principal, event["event_type"]):
            reason = "PRINCIPAL_REVOKED" if principal and principal["status"] != "active" else "NOT_AUTHORIZED_EVENT_TYPE"
            return _dead(state, reason, f"{state['log_row']['producer_id']} may not publish {event['event_type']}")
        return {}

    def dedup(state: EventState) -> dict[str, Any]:
        event = state["event"]
        verdict, detail = dedup_agent.check_duplicate(
            state["conn"], event["event_id"], event["source_id"], event["source_sequence"],
            state["log_row"]["raw_sha256"],
        )
        result = dedup_agent.dedup_node_result(verdict, detail)
        if result["outcome"] == "dead_lettered":
            return _dead(state, result["reason_code"], detail)
        if result["outcome"] == "duplicate":
            store.record_outcome(state["conn"], state["log_row"]["log_offset"], event["event_id"], "duplicate", None, None)
            return {"verdict": verdict, "outcome": "duplicate", "reason_code": None, "detail": detail}
        return {"verdict": verdict}

    def project(state: EventState) -> dict[str, Any]:
        effect = projection_agent.project(
            state["conn"], state["event"], state["log_row"], state["watermark"], state["max_seen"]
        )
        store.record_outcome(state["conn"], state["log_row"]["log_offset"], state["event"]["event_id"], "stored", effect, None)
        return {"outcome": "stored", "effect": effect}

    def after_validate(state: EventState) -> str:
        return END if state.get("outcome") == "dead_lettered" else "authorize"

    def after_authorize(state: EventState) -> str:
        return END if state.get("outcome") == "dead_lettered" else "dedup"

    def after_dedup(state: EventState) -> str:
        return "project" if state.get("verdict") == "new" else END

    graph = StateGraph(EventState)
    graph.add_node("validate", validate)
    graph.add_node("authorize", authorize)
    graph.add_node("dedup", dedup)
    graph.add_node("project", project)
    graph.set_entry_point("validate")
    graph.add_conditional_edges("validate", after_validate)
    graph.add_conditional_edges("authorize", after_authorize)
    graph.add_conditional_edges("dedup", after_dedup)
    graph.add_edge("project", END)
    return graph.compile()
