# ch48: Distributed Agent Execution with Queues

A durable task queue for claim summaries in an insurance claims workflow. Tasks arrive with an idempotency
key, workers take one task at a time under a lease and a concurrency limit, failed tasks retry with
exponential backoff up to 5 times, tasks that keep failing move to a dead-letter queue (DLQ), and a replay
tool returns them to the queue. The worker agent summarises a claim and never decides it.

## Architecture

- `app/tools.py`: `TaskQueue` (ready heap, lease table, idempotency index; every state change is persisted to
  the store and guarded by a lock), backoff (`base * 2^(retry-1)`, capped), `process_claim` (runs the side effect
  once per idempotency key and stores its result), PII masking for emails and phone numbers, role checks.
- `app/agent.py`: `WorkerAgent`, a plain worker loop (no approval gate, so no LangGraph). `step` claims one
  task, runs the summary, and completes or fails it. `drain` runs in simulated time. `run_concurrent` runs
  several worker threads. The agent always writes `decision: null`.
- `app/llm.py`: summariser adapter. `OfflineModel` is deterministic. `BedrockModel` uses Converse when
  `DIST_MODEL_PROVIDER=bedrock`.
- `app/mcp_server.py`: MCP server (FastMCP). It shares the API's runtime, so REST and MCP see one queue.
- `app/main.py`: FastAPI app. `X-Principal` identifies the caller (set by the gateway).
- Roles: `ops_lead` (enqueue, run workers, DLQ, drills), `claims_handler` (enqueue, view), `platform`
  (concurrency, view).
- Store: records in PostgreSQL (`pgvector/pgvector:pg16`) via JSONB, or in memory for tests.

```
POST /v1/tasks (Idempotency-Key) -> queued -> claim (lease) -> process_claim (effect once) -> done
                                       ^                              |
                                       +---- fail: backoff retry -----+ after 5 retries -> dead -> replay
```

## Endpoints

| Method | Path | Role | Purpose |
|---|---|---|---|
| GET | `/health/live` | none | Liveness |
| GET | `/health/ready` | none | Readiness, concurrency |
| POST | `/v1/tasks` | ops_lead, claims_handler | Submit a claim task; `Idempotency-Key` header (201 new, 200 duplicate) |
| GET | `/v1/tasks` | ops_lead, claims_handler, platform | List tasks, optionally `?status=` |
| GET | `/v1/tasks/{id}` | same | One task's status, attempts and result |
| GET | `/v1/queue/stats` | same | Counts by status and pending work |
| POST | `/v1/workers/run` | ops_lead | Run workers until the queue is empty, at the configured concurrency |
| PUT | `/v1/workers/concurrency` | platform | Set the number of workers (1 to 32) |
| GET | `/v1/dlq` | ops_lead | Tasks that exhausted their retries |
| POST | `/v1/dlq/{id}/replay` | ops_lead | Replay one dead task (409 if it is not dead) |
| POST | `/v1/drills/burst` | ops_lead | Enqueue a synthetic burst (1 to 5000) with injected failures, drain it, report lost tasks |

Swagger UI: `/docs`. OpenAPI: `/openapi.json`. Errors use `{"code", "message"}`.

## MCP tools

- `queue.enqueue(principal_id, idempotency_key, claim_id, notes)`: ops lead or claims handler.
- `queue.status(principal_id)`: counts and pending work.
- `dlq.replay(principal_id, task_id)`: ops lead only.

## Architecture and flow diagrams

Short forms are below. Full versions are in `docs/`.

```mermaid
flowchart LR
    Client["HTTP client"] --> API["app/main.py routes"]
    Host["MCP host"] --> MCP["app/mcp_server.py tools"]
    API --> Queue["app/tools.py TaskQueue"]
    MCP --> Queue
    API --> Worker["app/agent.py WorkerAgent"]
    Worker --> Queue
    Queue --> Store["app/store.py Store"]
```

```mermaid
sequenceDiagram
    participant C as Client
    participant API as app/main.py
    participant Q as TaskQueue
    C->>API: POST /v1/tasks (Idempotency-Key)
    API->>Q: enqueue(principal, key, payload)
    Q-->>API: task, created flag
    API-->>C: 201 queued or 200 duplicate
```

```mermaid
stateDiagram-v2
    [*] --> queued
    queued --> running: claim with lease
    running --> done: complete
    running --> queued: fail, backoff retry
    running --> dead: retries used up
    dead --> queued: DLQ replay
    done --> [*]
```

```mermaid
sequenceDiagram
    participant Host as MCP host
    participant Srv as app/mcp_server.py
    participant T as app/tools.py
    Host->>Srv: queue.enqueue or dlq.replay (principal_id)
    Srv->>T: authorize(role)
    T-->>Srv: allowed or AccessDenied
    Srv-->>Host: result or tool error
```

- [Architecture](docs/architecture.md)
- [Request flow](docs/request-flow.md)
- [Agentic flow](docs/agentic-flow.md)
- [MCP and agent invocations](docs/mcp-agent-invocations.md)

## Run with Docker Compose

```
docker compose up --build
curl http://localhost:19048/health/live
open http://localhost:19048/docs
```

Ports: API `19048`, Postgres `25048`. The demo database password is local-only.

## Tests

```
python -m pytest -q tests/unit --cov=app --cov-report=term
```

Measured: **30 passed** in about 1 second, line coverage **91%** of `app/`.

Acceptance criteria covered offline (names in `tests/unit/test_acceptance.py`):
- `test_zero_lost_tasks_in_a_5000_task_burst_with_injected_failures`: 5,000 tasks, injected transient and
  persistent failures; every task ends `done` or `dead`.
- `test_no_task_runs_twice_even_after_a_lease_expires_post_side_effect`: a worker crashes after the side effect;
  the reclaimed task reuses the stored effect, so the effect count stays at 1.
- `test_duplicate_submission_with_the_same_key_is_not_run_twice`
- `test_dlq_replay_succeeds_once_the_fault_is_fixed`
- `test_queue_drains_a_5000_task_burst_within_30_minutes`: measured in simulated time (backoff is simulated, not slept).
- `test_concurrency_limit_is_never_exceeded_and_nothing_is_lost`: 4 threads, peak overlap observed between 2 and 4.

Other tests: backoff sequence (2, 4, 8, 16, 32 s, capped at 300 s), lease expiry and reclaim, the DLQ path,
PII masking, the agent never deciding a claim, and the MCP tool list.

## Not exercised

- Amazon SQS (queue with DLQ), AWS Lambda / AWS Fargate (workers), Amazon DynamoDB (task status),
  Amazon Bedrock (`BedrockModel`, only with `DIST_MODEL_PROVIDER=bedrock`) and Amazon CloudWatch (queue depth)
  are not called by any test or by the compose stack. The queue is an in-process heap with the store as its
  persistence, so it is not a distributed broker.
- Criteria that need live AWS or real load: 5,000 tasks across real worker fleets, the 30-minute drain measured
  on AWS, and the replay tool run against production DLQs. Production readiness is not claimed.

## Docker check (recorded)

Run on this machine with `docker compose up -d --build`, then `docker compose down` (exit 0):

- `GET /health/live` returned `{"status":"ok"}` (HTTP 200).
- `POST /v1/tasks` as `ops-01` with an `Idempotency-Key` header returned HTTP 201, status `queued`.
- `POST /v1/workers/run` as `ops-01` returned HTTP 200: done 1, failed 0, concurrency 4.
- `GET /v1/queue/stats` as `ops-01` returned HTTP 200: counts `{"done": 1}`, pending 0.
- `POST /v1/drills/burst` as `ops-01` with `{"count": 50}` returned HTTP 200: enqueued 50, completed 50, dead 0,
  lost 0, failed attempts 5, simulated 2.0 s, within 30 minutes true.
- `GET /v1/dlq` as `ops-01` returned HTTP 200 with an empty list.
