# Chapter 93: City Transit Streaming Event Intelligence

A real-time assistant for transit controllers. Vehicle telemetry, station incidents, maintenance events and
service bulletins arrive as a stream. The platform keeps a current-state projection and a searchable event
history, and answers "what is happening now?" and "what happened at 08:00?" with labelled, cited evidence.
It says how old its evidence is, when the search index is behind, and when two sources disagree.

All events, stations, routes and playbooks are synthetic. This is a learning project from *Complete RAG
Engineering*, Chapter 93 (PRD: `projects/Complete_RAG_Engineering_Chapter_91-100_Project_PRDs/`).

## Run it

Requirements: Docker Desktop (Compose v2). Nothing else is needed for the local stack.

```bash
cp .env.example .env            # optional; defaults work for local runs
docker compose up --build       # first run builds the backend once, then the frontend
```

| Service | URL | Notes |
|---|---|---|
| UI | http://localhost:8202 | React, served by nginx |
| Control service (Swagger) | http://localhost:8104/docs | identity, schemas, policy, replay |
| Data service (Swagger) | http://localhost:8105/docs | producer gate, ask, projections |
| PostgreSQL 17 + pgvector | localhost:5442 | user `transit`, database `transit_events` |

The `migrate` service runs once: it applies `backend/app/db/schema.sql` and seeds demo principals.
The `processor` service runs the projector and the indexer. Check it with `docker compose ps`.

Stop with `docker compose down`. Keep the volume unless you want a clean database: `docker compose down -v`.

## Tests

```bash
docker compose --profile test run --rm tests        # 56 unit tests + 22 live tests against the running stack
```

- Unit tests (`backend/tests/unit`) need no database. They cover the event contract and reason codes, the
  producer gate (spoofing, unauthorised types, revocation), deduplication, bounded retries, question routing,
  watermark and correction rules, replay equivalence, freshness labelling, citation verification, prompt-injection
  quarantine, configuration guards and API documentation coverage.
- Live tests (`backend/tests/live`) run only when `LIVE_STACK=1`, which the compose `tests` service sets. They
  publish synthetic events through the gate and check the processed result: duplicates, late events, corrections,
  malformed events, index lag, stale labelling, as-of answers, replay, reconciliation and revocation.

To run the unit tests locally, use a virtualenv outside the project folder:
`python -m venv ~/venvs/ch93 && ~/venvs/ch93/bin/pip install -r backend/requirements.txt && cd backend && ~/venvs/ch93/bin/pytest tests/unit`.

## Architecture

```mermaid
flowchart LR
  P[Producers: vehicle gateway, ops centre, CMMS] -->|token + event| G[Producer gate<br/>data :8105]
  G -->|202 after append| L[(stream.event_log<br/>durable log)]
  L --> PR[Projector<br/>LangGraph: validate, authorise, dedup, project]
  PR --> E[(stream.events<br/>history)]
  PR --> PJ[(stream.projections<br/>current state)]
  PR -->|dead letters| DLQ[(stream.dead_letters)]
  E --> IX[Indexer<br/>embed, bounded retries]
  IX --> V[(retrieval.event_vectors<br/>pgvector)]
  R[(retrieval.reference_chunks<br/>playbooks, pgvector)]
  Q[Ask<br/>LangGraph: route, live, retrieve, freshness, generate, verify] --> PJ
  Q --> V
  Q --> R
  Q --> A[Answer with labelled citations]
```

The control service (:8104) owns principals, the event-type registry, stream policy, replay and
reconciliation. The data service (:8105) owns the gate and the query path. The processor has no HTTP port:
its health is a heartbeat row, checked by compose.

Design decisions are in `docs/ADR-001-streaming-broker-and-watermark.md`. The main ones: a Postgres log instead
of Kafka, last-writer-wins by event time with a watermark, and freshness labels that never call stale data current.

## Screenshots

Live operations (stream, lag, freshness per entity):

![Live operations](docs/screenshots/01-live-operations.png)

Ask about now (live state, citations, freshness, warnings):

![Ask now](docs/screenshots/02-ask-now.png)

Ask about a moment in time:

![Ask as of](docs/screenshots/03-ask-as-of.png)

Event simulator (closures, telemetry, a spoofed source and an injected note, all sent through the real gate):

![Event simulator](docs/screenshots/04-event-simulator.png)

Replay and reconcile (operator):

![Replay and reconcile](docs/screenshots/05-replay-reconcile.png)

Dead letters and gate decisions:

![Dead letters](docs/screenshots/06-dead-letters.png)

API reference (rendered from each service's OpenAPI document):

![API reference](docs/screenshots/07-api-reference.png)

Knowledge Base: About, Term Glossary, Tools and Frameworks, Explain the Code:

![About](docs/screenshots/08-kb-about.png)
![Glossary](docs/screenshots/09-kb-glossary.png)
![Tools](docs/screenshots/10-kb-tools.png)
![Explain the code](docs/screenshots/11-kb-code.png)

Check My Understanding (last item in the left menu, seven questions per Knowledge Base topic):

![Check my understanding](docs/screenshots/12-check-understanding.png)

Recapture after changing the UI: `pip install playwright && python -m playwright install chromium`, then
`python scripts/take_screenshots.py`.

## Knowledge Base (in the UI)

- **About this Project**: goals, personas, PRD acceptance tests mapped to their evidence, architecture, scope.
- **Term Glossary**: event time, watermark, correction, freshness labels, reason codes, replay terms.
- **Tools & Frameworks**: every technology used, with the file where it lives.
- **Explain the Code**: one event followed from the gate to the verified answer, file by file.
- **Check My Understanding** (bottom of the left menu): seven multiple-choice questions for each of the four topics.

## API

Every operation has a summary, tags, and documented response codes. The UI's API reference page reads the live
`/openapi.json` of both services. Main endpoints:

| Service | Method and path | Purpose | Auth |
|---|---|---|---|
| control | POST `/v1/auth/token` | exchange a principal secret for a token | none |
| control | GET `/v1/schemas` | event contract registry | none |
| control | GET `/v1/consumers` | checkpoints, lag, processor health, outcomes | none |
| control | GET/PUT `/v1/config`, `/v1/config/{key}` | stream policy | read none; write operator |
| control | GET `/v1/principals`, POST `/v1/principals/{id}/revoke`, `/reinstate` | producers and operators | operator |
| control | GET `/v1/dead-letters`, `/v1/gate-decisions` | evidence | operator |
| control | POST `/v1/replays`, `/v1/reconcile`, `/v1/projections/rebuild` | operations | operator |
| data | POST `/v1/events` | publish one event (202, 401, 403, 413, 429, 503) | producer token |
| data | POST `/v1/ask` | question with freshness and citations | none |
| data | GET `/v1/live/projections`, `/v1/events`, `/v1/events/{id}`, `/v1/status` | state, history, status | none |
| data | POST `/v1/references/ingest` | index playbooks | operator |

Producer token example: `POST /v1/auth/token` with `{"principal_id":"vehicle-gateway","secret":"demo-vg-secret-93"}`.
The secrets are synthetic and listed in `backend/data/fixtures/principals.json`.

## Evaluation

`docs/evaluation-report.md` reports measured numbers from `scripts/run_evaluation.py` against the live stack:
event-to-searchable latency (about 0.27 s p50), duplicates absorbed with no version change, late and corrected
events, index-lag partial results, a 2 s recovery after the processor was stopped, reconciliation, and keyword
groundedness on 12 queries. Raw output: `docs/evaluation-results.json`.

## Azure

`deploy/azure/main.bicep` defines Container Apps for the three backend roles, PostgreSQL Flexible Server with
`azure.extensions = VECTOR`, Azure OpenAI with `text-embedding-3-large` (1536 dimensions) and a chat deployment,
and the feature flags `FF_AZURE_EMBEDDINGS_ENABLED` and `FF_AZURE_CHAT_ENABLED` as environment variables.
**The template is not validated and nothing was deployed.** No `az` CLI or Bicep compiler was run in this
project. Before use: run `az bicep build`, move the secrets to Key Vault references, and remove the key that
the template reads with `listKeys()` from plain environment variables.

## Limitations

- Synthetic data only. The stations, routes, vehicles and playbooks are invented.
- Azure is not deployed. Bicep is unvalidated. The Azure embedding and chat paths are coded but were not exercised.
- The default embedder is lexical (hashing), so semantic recall is weak. Enable the Azure flags for real embeddings.
- The default answerer is extractive. The Azure chat path is wired through LangChain but was not run.
- The broker is a Postgres table. It is not a high-throughput broker (see ADR-001).
- Queries are not authenticated; only producers and operators are. A real deployment needs identity on reads.
- Demo secrets are in the repository for local use. Production needs Key Vault and asymmetric signing.
- Keyword groundedness is a proxy, not a faithfulness judgement.
- Injection defence is a pattern list (six patterns) plus quarantine, not a complete defence.
