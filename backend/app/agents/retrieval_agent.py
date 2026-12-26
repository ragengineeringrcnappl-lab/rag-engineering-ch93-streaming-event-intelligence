"""Retrieval agent. Searches the incremental event index and the reference index with pgvector.

Live ("now") evidence excludes superseded events and history-only effects. Historical ("as_of") evidence
is limited to events that happened at or before the requested time. Index lag is measured as the number
of stored events the indexer has not yet embedded. The retrieval result says whether it is partial."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from app.streaming import rules


def index_pending(conn) -> int:
    row = conn.execute(
        "SELECT count(*) AS n FROM stream.events WHERE log_offset > "
        "(SELECT last_offset FROM stream.consumer_checkpoints WHERE consumer = 'indexer')"
    ).fetchone()
    return int(row["n"])


def _vector(embedder, text: str) -> str:
    return "[" + ",".join(f"{v:.8f}" for v in embedder.embed_query(text)) + "]"


def search_events(conn, embedder, question: str, model_id: str, mode: str, as_of: datetime | None,
                  route_id: str | None, top_k: int) -> list[dict[str, Any]]:
    literal = _vector(embedder, question)
    if mode == "now":
        sql = (
            "SELECT v.*, e.payload, e.source_id, e.source_sequence, e.event_type, e.location_id, "
            "       (v.embedding <=> %s::vector) AS distance "
            "FROM retrieval.event_vectors v JOIN stream.events e USING (event_id) "
            "WHERE v.embedding_model = %s AND v.superseded = false AND v.effect = ANY(%s)"
        )
        params: list[Any] = [literal, model_id, list(rules.APPLIED_EFFECTS)]
    else:
        sql = (
            "SELECT v.*, e.payload, e.source_id, e.source_sequence, e.event_type, e.location_id, "
            "       (v.embedding <=> %s::vector) AS distance "
            "FROM retrieval.event_vectors v JOIN stream.events e USING (event_id) "
            "WHERE v.embedding_model = %s AND v.event_time <= %s"
        )
        params = [literal, model_id, as_of]
    if route_id:
        sql += " AND %s = ANY(v.route_ids)"
        params.append(route_id)
    sql += " ORDER BY distance LIMIT %s"
    params.append(top_k)
    return [dict(r) for r in conn.execute(sql, params).fetchall()]


def search_references(conn, embedder, question: str, model_id: str, top_k: int) -> list[dict[str, Any]]:
    literal = _vector(embedder, question)
    rows = conn.execute(
        "SELECT doc_id, chunk_index, title, doc_kind, content, doc_version, (embedding <=> %s::vector) AS distance "
        "FROM retrieval.reference_chunks WHERE embedding_model = %s ORDER BY distance LIMIT %s",
        (literal, model_id, top_k),
    ).fetchall()
    return [dict(r) for r in rows]
