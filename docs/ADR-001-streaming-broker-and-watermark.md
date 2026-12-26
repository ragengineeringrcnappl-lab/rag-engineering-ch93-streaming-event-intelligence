# ADR-001: Postgres event log as the broker, and the watermark and correction policy

Status: accepted for the learner project. Scope: Chapter 93, city transit operations.

## Context

The PRD (section 5) describes event producers, a durable broker, a schema registry, a stream processor, a
current-state projection, an incremental retrieval index, and a query router. Section 8 asks for
backpressure, bounded retries, replay-safe side effects and observable consumer lag. Section 6 defines the
`TransitEvent` contract. Section 4 asks for a configurable watermark and correction policy.

The brief for this project says: use a Postgres-backed event log in docker compose unless the PRD requires
Kafka. The PRD says "durable broker", not Kafka.

## Decision 1: the broker is a Postgres log table

- `stream.event_log` is an append-only table with a `BIGSERIAL` offset. The producer gate appends and returns
  202 with the offset. Consumers read by offset and keep a checkpoint (`stream.consumer_checkpoints`).
- Two consumers exist: `projector` (log to events and projections) and `indexer` (events to pgvector). Each has
  its own checkpoint, so index lag is measurable and the index can be paused.
- Each log entry is processed in its own transaction together with the checkpoint update. A crash between
  steps replays safely, because duplicates are recognised by `event_id` and `(source_id, source_sequence)`.
- One active projector is enforced with `pg_try_advisory_lock`.

Alternatives considered:

| Option | Why not chosen here |
|---|---|
| Kafka or Redpanda | Adds a cluster, a schema registry service and more compose services for a lab. The PRD does not require it. The contract and the consumer model carry over if the team later moves to a real broker. |
| Azure Event Hubs | Right for production, but not runnable offline in compose. The processor's consumer model maps to Event Hubs partitions. |
| Postgres log (chosen) | Runs in one compose command, is transactional with the projection and checkpoint, and is easy to inspect. Its limit is throughput: it is not a substitute for a broker at city-wide telemetry rates. |

Known consequence: the log and the projections share one database. A database outage stops ingestion, and
the gate answers 503 `LOG_UNAVAILABLE` so producers retry with backoff. Backlog is bounded by
`BACKLOG_LIMIT` (429 with Retry-After) so a slow processor cannot grow the queue without limit.

## Decision 2: event time drives the state, with a watermark

- Projections are last-writer-wins by `(event_time, source_sequence, event_id)`. The arrival order therefore
  does not change the final state for ordinary events. Test: `test_arrival_order_does_not_change_final_state`.
- The watermark is `max event_time seen - allowed_lateness` (default 300 s, configurable through the control
  service). An ordinary event older than the watermark is stored with effect `late_rejected`. It stays in the
  history and never changes the state.
- An event inside the window that is older than the current state is stored as `superseded_out_of_order`.
- An event inside the window that is newer than the newest processed event but older than it in time is
  applied with effect `applied_late`.
- A correction (`incident.correction`) that names the current state's event is applied even if late. Otherwise
  it follows last-writer-wins and may be recorded only (`correction_recorded`). The original is never deleted;
  it is marked `superseded_by` when the correction is indexed.

Why 5 minutes: Transit AVL and incident feeds commonly arrive within a few minutes of the event. Five minutes
is an illustrative default, not a measured one. It is configurable at run time (`PUT /v1/config/...`).

Replay: `rebuild` and `reconcile` fold the stored events in log-offset order using the same `apply_event`
function as live processing. Equal log in, equal projection out. Arrival order can differ from the log order
only if the watermark rejected an event, which is recorded in history.

## Decision 3: freshness is labelled, not hidden

- Two windows exist. `live_max_age_seconds` (default 900 s) decides CURRENT versus STALE. `index_max_lag_events`
  (default 50) decides when the index is too far behind for narrative evidence.
- Evidence is never described as current unless it is within the live window. Stale text says "last reported".
- With `FF_INDEX_LAG_GUARD_ENABLED` on, a "now" answer leaves vector evidence out when the index lag exceeds
  the threshold, and reports `index_status: excluded`.

## Consequences

- Good: the whole pipeline runs in one compose command. It is transactional and easy to test. The policy is pure
  functions and is unit tested without a database.
- Cost: throughput is limited by one Postgres instance. The processor is a single active consumer.
- Migration path: keep the contract (`TransitEvent`), the rules module and the projection model. Replace the
  log and consumer plumbing with a broker client. The watermark and correction policy do not change.

## Security note

Producers authenticate with HMAC tokens and are checked at publish time (source identity and event type) and
again by the processor. Trusted operational types are restricted to named producers. Production should use an
asymmetric key or Entra ID workload identity; the demo secrets are synthetic.
