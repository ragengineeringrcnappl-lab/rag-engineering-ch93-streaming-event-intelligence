"""LangGraph workflow for the event-to-answer path (one question):

    route -> live -> retrieve -> freshness -> generate -> verify

route decides "now" vs "as_of"; live reads projections (current or folded to a point in time);
retrieve searches the event and reference indexes; freshness labels evidence and reports partial
results; generate answers from labelled passages; verify keeps only answers whose citations resolve."""

from __future__ import annotations

from datetime import datetime
from typing import Any, TypedDict

from langgraph.graph import END, StateGraph

from app.agents import citation_verifier_agent, freshness_agent, generation_agent, live_state_agent, question_router_agent, retrieval_agent
from app.streaming import store

CAUTION = "Caution: the newest cited evidence is stale and may no longer be current. "


class QueryState(TypedDict, total=False):
    question: str
    mode: str
    as_of_req: datetime | None
    route_req: str | None
    top_k: int
    now: datetime
    route: Any
    cfg: dict[str, Any]
    projections: list[dict[str, Any]]
    pending: int
    events: list[dict[str, Any]]
    references: list[dict[str, Any]]
    built: dict[str, Any]
    answer: str
    answer_source: str
    cited: list[dict[str, Any]]


def build_query_graph(deps):
    def route(state: QueryState) -> dict[str, Any]:
        return {"route": question_router_agent.route_question(
            state["question"], state["mode"], state["as_of_req"], state["now"], state["route_req"])}

    def live(state: QueryState) -> dict[str, Any]:
        r = state["route"]
        with deps.pool.connection() as conn:
            cfg = store.get_config(conn)
            if r.mode == "now":
                projections = live_state_agent.live_projections(conn, state["now"], int(cfg["live_max_age_seconds"]), r.route_id)
            else:
                projections = live_state_agent.state_as_of(conn, r.as_of, state["now"], int(cfg["live_max_age_seconds"]), r.route_id)
            pending = retrieval_agent.index_pending(conn)
        return {"cfg": cfg, "projections": projections, "pending": pending}

    def retrieve(state: QueryState) -> dict[str, Any]:
        r = state["route"]
        cfg = state["cfg"]
        excluded = r.mode == "now" and deps.flags["index_lag_guard_enabled"] and state["pending"] > int(cfg["index_max_lag_events"])
        with deps.pool.connection() as conn:
            events = [] if excluded else retrieval_agent.search_events(
                conn, deps.embedder, state["question"], deps.embedding_model_id, r.mode, r.as_of, r.route_id, state["top_k"])
            references = retrieval_agent.search_references(conn, deps.embedder, state["question"], deps.embedding_model_id, state["top_k"])
        return {"events": events, "references": references}

    def freshness(state: QueryState) -> dict[str, Any]:
        r = state["route"]
        built = freshness_agent.build(
            now=state["now"], mode=r.mode, as_of=r.as_of, projections=state["projections"],
            events=state["events"], references=state["references"], pending=state["pending"], cfg=state["cfg"],
            guard_enabled=deps.flags["index_lag_guard_enabled"], top_k=state["top_k"],
        )
        return {"built": built}

    async def generate(state: QueryState) -> dict[str, Any]:
        passages = state["built"]["passages"]
        answer = await generation_agent.generate(deps.answerer, state["question"], passages)
        return {"answer": answer, "answer_source": deps.answerer.model_id if answer else "none"}

    def verify(state: QueryState) -> dict[str, Any]:
        passages = state["built"]["passages"]
        answer, cited, _removed = citation_verifier_agent.verify(state.get("answer", ""), passages)
        if state.get("answer") and not cited:
            return {"answer": "", "answer_source": "withheld: no verifiable citation", "cited": []}
        if any(c["freshness"] == "stale" for c in cited):
            answer = CAUTION + answer
        return {"answer": answer, "cited": cited}

    graph = StateGraph(QueryState)
    graph.add_node("route", route)
    graph.add_node("live", live)
    graph.add_node("retrieve", retrieve)
    graph.add_node("freshness", freshness)
    graph.add_node("generate", generate)
    graph.add_node("verify", verify)
    graph.set_entry_point("route")
    for a, b in [("route", "live"), ("live", "retrieve"), ("retrieve", "freshness"),
                 ("freshness", "generate"), ("generate", "verify"), ("verify", END)]:
        graph.add_edge(a, b)
    return graph.compile()
