-- Chapter 93 schema. Idempotent: safe to run on every deploy (see app/db/migrate.py).
-- Schemas: control (principals, config), stream (broker log, events, projections, DLQ, checkpoints),
-- retrieval (incremental vector indexes), audit (append-only gate decisions).

CREATE EXTENSION IF NOT EXISTS vector;
CREATE SCHEMA IF NOT EXISTS control;
CREATE SCHEMA IF NOT EXISTS stream;
CREATE SCHEMA IF NOT EXISTS retrieval;
CREATE SCHEMA IF NOT EXISTS audit;

-- ---------- control ------------------------------------------------------
CREATE TABLE IF NOT EXISTS control.principals (
    principal_id         TEXT PRIMARY KEY,
    kind                 TEXT NOT NULL CHECK (kind IN ('producer', 'operator')),
    secret_sha256        TEXT NOT NULL,
    allowed_event_types  TEXT[] NOT NULL DEFAULT '{}',
    status               TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'revoked')),
    revoked_reason       TEXT,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS control.stream_config (
    key         TEXT PRIMARY KEY,
    value       JSONB NOT NULL,
    updated_by  TEXT NOT NULL DEFAULT 'system',
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

INSERT INTO control.stream_config (key, value) VALUES
    ('allowed_lateness_seconds', '300'),
    ('live_max_age_seconds', '900'),
    ('conflict_window_seconds', '300'),
    ('index_max_lag_events', '50'),
    ('indexer_enabled', 'true')
ON CONFLICT (key) DO NOTHING;

-- ---------- stream: broker log (the durable event log) ------------------
CREATE TABLE IF NOT EXISTS stream.event_log (
    log_offset   BIGSERIAL PRIMARY KEY,
    received_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    producer_id  TEXT NOT NULL,
    raw          JSONB NOT NULL,
    raw_sha256   TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS stream.consumer_checkpoints (
    consumer        TEXT PRIMARY KEY,
    last_offset     BIGINT NOT NULL DEFAULT 0,
    max_event_time  TIMESTAMPTZ,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

INSERT INTO stream.consumer_checkpoints (consumer) VALUES ('projector'), ('indexer')
ON CONFLICT (consumer) DO NOTHING;

CREATE TABLE IF NOT EXISTS stream.heartbeats (
    service  TEXT PRIMARY KEY,
    beat_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- One row per processed log offset: stored, duplicate or dead_lettered. Drives the metrics.
CREATE TABLE IF NOT EXISTS stream.processing_outcomes (
    log_offset   BIGINT PRIMARY KEY,
    event_id     TEXT,
    outcome      TEXT NOT NULL CHECK (outcome IN ('stored', 'duplicate', 'dead_lettered')),
    effect       TEXT,
    reason_code  TEXT,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS stream.dead_letters (
    id           BIGSERIAL PRIMARY KEY,
    log_offset   BIGINT NOT NULL UNIQUE,
    producer_id  TEXT NOT NULL,
    event_id     TEXT,
    reason_code  TEXT NOT NULL,
    detail       TEXT NOT NULL,
    raw          JSONB NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ---------- stream: validated event history (append-only in practice) ----
CREATE TABLE IF NOT EXISTS stream.events (
    event_id             TEXT PRIMARY KEY,
    event_type           TEXT NOT NULL,
    vehicle_or_asset_id  TEXT NOT NULL,
    route_id             TEXT NOT NULL,
    location_id          TEXT NOT NULL,
    event_time           TIMESTAMPTZ NOT NULL,
    ingest_time          TIMESTAMPTZ NOT NULL,
    source_id            TEXT NOT NULL,
    source_sequence      BIGINT NOT NULL,
    schema_version       TEXT NOT NULL,
    payload              JSONB NOT NULL,
    correlation_id       TEXT NOT NULL,
    entity_id            TEXT NOT NULL,
    content_sha256       TEXT NOT NULL,
    log_offset           BIGINT NOT NULL UNIQUE,
    effect               TEXT NOT NULL CHECK (effect IN (
                             'applied', 'applied_late', 'correction_applied',
                             'superseded_out_of_order', 'late_rejected', 'correction_recorded')),
    projected_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (source_id, source_sequence)
);
CREATE INDEX IF NOT EXISTS events_time_idx ON stream.events (event_time);
CREATE INDEX IF NOT EXISTS events_entity_idx ON stream.events (entity_id, event_time);

CREATE TABLE IF NOT EXISTS stream.corrections (
    correction_event_id  TEXT PRIMARY KEY REFERENCES stream.events (event_id),
    supersedes_event_id  TEXT NOT NULL,
    recorded_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS corrections_target_idx ON stream.corrections (supersedes_event_id);

-- Current-state projection: one row per entity, last-writer-wins by event time.
CREATE TABLE IF NOT EXISTS stream.projections (
    entity_id             TEXT PRIMARY KEY,
    entity_kind           TEXT NOT NULL,
    state                 JSONB NOT NULL,
    route_ids             TEXT[] NOT NULL DEFAULT '{}',
    last_event_id         TEXT NOT NULL,
    last_event_time       TIMESTAMPTZ NOT NULL,
    last_source_sequence  BIGINT NOT NULL,
    last_ingest_time      TIMESTAMPTZ NOT NULL,
    projection_version    INT NOT NULL,
    freshness_lag_ms      BIGINT NOT NULL,
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ---------- retrieval: incremental indexes --------------------------------
CREATE TABLE IF NOT EXISTS retrieval.event_vectors (
    event_id         TEXT PRIMARY KEY REFERENCES stream.events (event_id),
    entity_id        TEXT NOT NULL,
    route_ids        TEXT[] NOT NULL DEFAULT '{}',
    event_time       TIMESTAMPTZ NOT NULL,
    ingest_time      TIMESTAMPTZ NOT NULL,
    effect           TEXT NOT NULL,
    content          TEXT NOT NULL,
    injection_flags  TEXT[] NOT NULL DEFAULT '{}',
    embedding        vector(1536) NOT NULL,
    embedding_model  TEXT NOT NULL,
    superseded       BOOLEAN NOT NULL DEFAULT false,
    superseded_by    TEXT,
    index_version    INT NOT NULL,
    indexed_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS event_vectors_hnsw ON retrieval.event_vectors USING hnsw (embedding vector_cosine_ops);

CREATE TABLE IF NOT EXISTS retrieval.reference_chunks (
    doc_id           TEXT NOT NULL,
    chunk_index      INT NOT NULL,
    title            TEXT NOT NULL,
    doc_kind         TEXT NOT NULL,
    content          TEXT NOT NULL,
    content_sha256   TEXT NOT NULL,
    embedding        vector(1536) NOT NULL,
    embedding_model  TEXT NOT NULL,
    doc_version      TEXT NOT NULL,
    PRIMARY KEY (doc_id, chunk_index)
);
CREATE INDEX IF NOT EXISTS reference_chunks_hnsw ON retrieval.reference_chunks USING hnsw (embedding vector_cosine_ops);

-- ---------- audit (append-only evidence) ----------------------------------
CREATE TABLE IF NOT EXISTS audit.gate_decisions (
    id            BIGSERIAL PRIMARY KEY,
    decided_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    principal_id  TEXT,
    event_id      TEXT,
    event_type    TEXT,
    decision      TEXT NOT NULL,
    reason_code   TEXT NOT NULL
);

CREATE OR REPLACE FUNCTION audit.reject_mutation() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'audit rows are append-only';
END;
$$;

DROP TRIGGER IF EXISTS gate_decisions_append_only ON audit.gate_decisions;
CREATE TRIGGER gate_decisions_append_only
    BEFORE UPDATE OR DELETE ON audit.gate_decisions
    FOR EACH ROW EXECUTE FUNCTION audit.reject_mutation();
