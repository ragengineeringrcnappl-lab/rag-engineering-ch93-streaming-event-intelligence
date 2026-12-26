# Evaluation report: Chapter 93 streaming transit events

All numbers come from one run of `scripts/run_evaluation.py` against the running compose stack on a
laptop (Docker Desktop, PostgreSQL 17 with pgvector, offline hashing embedder). Raw output:
`docs/evaluation-results.json` (run 2026-12-26, 03:11 UTC). Data is synthetic.

Re-run: `docker compose up -d`, then `python3 scripts/run_evaluation.py` (add `--skip-recovery` to keep the
processor running). Numbers vary from run to run; the figures below are from the run named above.

## 1. Ingestion, indexing and lag (60 telemetry events in one burst)

| Measure | Result |
|---|---|
| Gate acknowledgement (POST to 202), p50 / p95 / max | 2.2 ms / 3.7 ms / 6.4 ms |
| Event to searchable (client send to index row present), p50 / p95 / max | 273 ms / 280 ms / 281 ms (60 of 60 measured) |
| Peak projector backlog during the burst | 26 log entries |
| Drain time after the last acknowledgement | 0.13 s |

Measurement note: the searchable time is measured by polling `GET /v1/events/{id}`, so it includes the poll
interval (about 50 ms) and the HTTP round trips.

## 2. Streaming versus periodic batch refresh (same arrival times)

| Refresh policy | Mean delay to visibility | p95 delay |
|---|---|---|
| Streaming (measured above) | 0.27 s (p50) | 0.28 s |
| Batch refresh every 60 s (simulated on the same arrival times) | 36.0 s | 36.0 s |

The batch figure is a simulation: each event becomes visible at the next whole-minute boundary. It is not a
run of a batch pipeline. A batch refresh every 60 s would make the controller's "now" answer up to a minute old.

## 3. Duplicates

| Measure | Result |
|---|---|
| Duplicates sent (identical event_id and content) | 20 |
| Duplicates absorbed (outcome `duplicate`) | 20 |
| Projection versions changed by duplicates | 0 |
| Duplicate rate of all publishes in the phase | 25 % (20 of 80) |

## 4. Late events, corrections, malformed events

| Measure | Result |
|---|---|
| Late event, 3 hours old | `late_rejected`: kept in history, state unchanged |
| Correction propagation (POST to projection shows it) | 197 ms |
| Malformed event time (naive timestamp) | dead-lettered, `INVALID_TIMESTAMP` |
| Unknown event type (`train.teleport`) | refused at the gate with `NOT_AUTHORIZED_EVENT_TYPE` (never logged) |

The gate refuses before the log for types a producer may not publish. Schema faults that pass the gate
(here, a naive timestamp) are dead-lettered by the processor.

## 5. Query freshness and groundedness

| Measure | Result |
|---|---|
| Evaluation queries | 12 (`backend/data/fixtures/eval_queries.json`) |
| Answers with at least one verified citation | 12 of 12 |
| Answers withheld for lack of a verifiable citation | 0 |
| Expected keywords present in the cited evidence | 12 of 12 (support rate 1.0) |
| Query latency (ask to response), p50 / p95 | 5.4 ms / 7.2 ms (offline extractive answerer) |
| Warnings raised across the set | STALE_EVIDENCE (EQ-05, EQ-12), INJECTION_QUARANTINED (EQ-11) |

Limitation of the groundedness figure: it is a keyword proxy, not a judge. It shows the cited evidence contains
the expected terms. It does not show the answer is faithful to that evidence. With the offline extractive
answerer, answers are sentence selections, which makes the proxy meaningful but narrow. Azure chat was not
run, so no LLM groundedness is reported.

## 6. Index lag and partial results

| Measure | Result |
|---|---|
| Indexer disabled, 10 events published | 10 events not yet searchable |
| "Now" answer during lag | `partial_result: true`, `index_status: lagging` |
| Time to catch up after re-enabling the indexer | 0.25 s |

## 7. Broker recovery (processor stopped)

| Measure | Result |
|---|---|
| Events published while the processor was down | 30 (all accepted at the gate, 202) |
| Backlog while down | 30 log entries |
| Time from processor start to zero backlog | 2.1 s |
| Dead letters added by the recovery | 0 |

Recovery shows no retry amplification: the backlog drains at the batch rate, with no extra dead letters.

## 8. Replay and reconciliation

| Measure | Result |
|---|---|
| Reconcile (fold of stored events versus live projection) | reconciled: true |
| Entities compared | 185 live, 185 replayed |
| Events replayed | 427 applied-type events |

The live test suite also replays the projector from offset 0 and checks that outcomes, event rows and
projection versions do not change.

## Limitations

- One laptop, one Postgres instance, a few hundred events. These are not capacity figures.
- The embedder is lexical (hashing). Semantic recall was not measured, and Azure text-embedding-3-large was not run.
- Keyword groundedness is a proxy (section 5).
- The batch comparison is a simulation on the same arrival times, not a measured batch pipeline.
- No adversarial injection suite beyond the six patterns in `backend/app/streaming/rules.py`.
