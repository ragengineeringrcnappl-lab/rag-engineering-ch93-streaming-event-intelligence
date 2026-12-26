"""Stream processor. Two consumers read the durable log, each with its own checkpoint:

  projector  stream.event_log -> event_graph (validate, authorize, dedup, project) -> stream.events, stream.projections
  indexer    stream.events    -> indexing_agent -> retrieval.event_vectors (bounded retries, then dead-letter)

Each step commits its writes and its checkpoint in one transaction, so a crash between steps replays
safely: duplicates are detected and change nothing. A Postgres advisory lock makes one projector active
at a time. Run: python -m app.streaming.processor"""

from __future__ import annotations

import logging
import os
import sys
import time

from app.agents import dead_letter_agent, indexing_agent
from app.config import load_settings
from app.llm.embeddings import build_embedder
from app.feature_flags import load_flags
from app.streaming import rules, store
from app.workflows.event_graph import build_event_graph

log = logging.getLogger("processor")
PROJECTOR_LOCK = 930093


def heartbeat(conn, service: str) -> None:
    conn.execute(
        "INSERT INTO stream.heartbeats (service, beat_at) VALUES (%s, now()) "
        "ON CONFLICT (service) DO UPDATE SET beat_at = now()",
        (service,),
    )


def process_projector_batch(pool, graph, batch_size: int) -> int:
    with pool.connection() as conn:
        cfg = store.get_config(conn)
        ckpt = store.get_checkpoint(conn, "projector")
        rows = conn.execute(
            "SELECT * FROM stream.event_log WHERE log_offset > %s ORDER BY log_offset LIMIT %s",
            (ckpt["last_offset"], batch_size),
        ).fetchall()
    lateness = int(cfg["allowed_lateness_seconds"])
    for row in rows:
        with pool.connection() as conn:
            with conn.transaction():
                ckpt = store.get_checkpoint(conn, "projector", for_update=True)
                if row["log_offset"] <= ckpt["last_offset"]:
                    continue  # already processed by an earlier run (replay guard)
                max_seen = ckpt["max_event_time"]
                state = graph.invoke({
                    "conn": conn, "log_row": row, "now": _now(), "max_seen": max_seen,
                    "watermark": rules.watermark_for(max_seen, lateness),
                })
                new_max = max_seen
                event = state.get("event")
                if event is not None and state.get("outcome") == "stored":
                    new_max = rules.next_max_event_time(max_seen, event["event_time"])
                store.set_checkpoint(conn, "projector", row["log_offset"], new_max)
    return len(rows)


def process_indexer_batch(pool, embedder, model_id: str, batch_size: int, max_retries: int, sleep=time.sleep) -> int:
    with pool.connection() as conn:
        cfg = store.get_config(conn)
        if str(cfg.get("indexer_enabled", True)).lower() not in ("true", "1"):
            return 0
        ckpt = store.get_checkpoint(conn, "indexer")
        rows = conn.execute(
            "SELECT * FROM stream.events WHERE log_offset > %s ORDER BY log_offset LIMIT %s",
            (ckpt["last_offset"], batch_size),
        ).fetchall()
    for row in rows:
        row = dict(row)

        def write(row=row) -> None:
            with pool.connection() as conn:
                with conn.transaction():
                    indexing_agent.index_event(conn, embedder, row, model_id)
                    store.set_checkpoint(conn, "indexer", row["log_offset"], None)

        ok, attempts, error = indexing_agent.with_bounded_retries(write, max_retries, sleep)
        if not ok:
            log.error("index update failed for %s after %d attempts: %s", row["event_id"], attempts, error)
            with pool.connection() as conn:
                with conn.transaction():
                    raw = conn.execute("SELECT * FROM stream.event_log WHERE log_offset = %s", (row["log_offset"],)).fetchone()
                    dead_letter_agent.dead_letter(conn, raw, "INDEX_UPDATE_FAILED",
                                                  f"{attempts} attempts failed: {error}", row["event_id"])
                    store.set_checkpoint(conn, "indexer", row["log_offset"], None)
    return len(rows)


def _now():
    from datetime import datetime, timezone

    return datetime.now(timezone.utc)


def run_forever() -> None:  # pragma: no cover - long-running loop, exercised by the compose stack
    import psycopg
    from psycopg_pool import ConnectionPool
    from psycopg.rows import dict_row

    settings = load_settings()
    flags = load_flags()
    embedder = build_embedder(settings, flags)
    pool = ConnectionPool(settings.database_url, min_size=1, max_size=4, open=True, timeout=30,
                          kwargs={"row_factory": dict_row})
    graph = build_event_graph()
    lock_conn = psycopg.connect(settings.database_url, autocommit=True)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    log.info("processor started; embedding model %s", settings.embedding_model_id)
    while True:
        try:
            with pool.connection() as conn:
                heartbeat(conn, "processor")
            locked = lock_conn.execute("SELECT pg_try_advisory_lock(%s)", (PROJECTOR_LOCK,)).fetchone()[0]
            moved = 0
            if locked:
                moved += process_projector_batch(pool, graph, settings.processor_batch_size)
            moved += process_indexer_batch(pool, embedder, settings.embedding_model_id,
                                           settings.processor_batch_size, settings.index_max_retries)
            if not moved:
                time.sleep(settings.processor_poll_seconds)
        except Exception as exc:  # noqa: BLE001 - keep the loop alive, back off, never spin
            log.exception("processor batch failed: %s", exc)
            time.sleep(min(5.0, settings.processor_poll_seconds * 10))


def healthy(database_url: str, max_age_seconds: int = 30) -> bool:
    import psycopg

    with psycopg.connect(database_url) as conn:
        row = conn.execute(
            "SELECT now() - beat_at < make_interval(secs => %s) AS ok FROM stream.heartbeats WHERE service = 'processor'",
            (max_age_seconds,),
        ).fetchone()
    return bool(row and row[0])


if __name__ == "__main__":  # pragma: no cover
    if len(sys.argv) > 1 and sys.argv[1] == "healthcheck":
        sys.exit(0 if healthy(os.getenv("DATABASE_URL", "")) else 1)
    run_forever()
