"""HTTP API for the distributed queue. Swagger UI at /docs, OpenAPI at /openapi.json.

Callers identify themselves with the X-Principal header set by the gateway; roles decide access.
PRD: PRD-CH48-DISTRIBUTED-AGENT-QUEUES.
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from typing import Any, AsyncIterator

from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from app import mcp_server
from app import tools as queue_tools
from app.agent import WorkerAgent
from app.config import Settings, get_settings
from app.llm import build_model
from app.seed import seed, synthetic_claims
from app.store import Store, build_store
from app.tools import AccessDenied, Clock, TaskQueue

_state: dict[str, Any] = {}


def build_runtime(store: Store, settings: Settings) -> dict[str, Any]:
    seed(store)
    start = max([t.get("visible_at") or 0.0 for t in store.list("task")], default=0.0)
    clock = Clock(start)
    queue = TaskQueue(store, clock, settings.max_retries, settings.backoff_base_s, settings.backoff_cap_s, settings.lease_s)
    worker = WorkerAgent(queue, store, build_model(settings), clock)
    return {"store": store, "settings": settings, "clock": clock, "queue": queue, "worker": worker}


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    settings = get_settings()
    _state.update(build_runtime(build_store(settings.database_url), settings))
    mcp_server.bind_runtime(_state)
    yield


app = FastAPI(
    title="Distributed Agent Execution with Queues (ch48)",
    version="0.1.0",
    description="Durable task queue for claim summaries: idempotency keys, leased claims, retries with backoff, "
                "a dead-letter queue and replay, and a concurrency limit for workers. Synthetic claims only. "
                "PRD: PRD-CH48-DISTRIBUTED-AGENT-QUEUES.",
    lifespan=lifespan,
)


class ErrorOut(BaseModel):
    code: str
    message: str


class ClaimIn(BaseModel):
    claim_id: str = Field(min_length=3, max_length=40, examples=["CLM-000123"])
    notes: str = Field(min_length=1, max_length=2000, examples=["Hail damage to windscreen. Contact tester@example.com."])


class TaskOut(BaseModel):
    id: str
    idempotency_key: str
    status: str
    attempts: int
    visible_at: float
    last_error: str | None = None
    result: dict[str, Any] | None = None


class StatsOut(BaseModel):
    counts: dict[str, int]
    pending: int
    sim_time_s: float


class RunOut(BaseModel):
    done: int
    failed: int
    concurrency: int


class ConcurrencyIn(BaseModel):
    concurrency: int = Field(ge=1, le=32)


class ConcurrencyOut(BaseModel):
    concurrency: int


class BurstIn(BaseModel):
    count: int = Field(default=500, ge=1, le=5000, description="Synthetic claims to enqueue and drain")


class BurstOut(BaseModel):
    enqueued: int
    completed: int
    dead: int
    lost: int
    failed_attempts: int
    sim_seconds: float
    within_30_minutes: bool


def _authorize(roles: set[str], x_principal: str | None) -> None:
    try:
        queue_tools.authorize(_state["store"], x_principal, roles)
    except AccessDenied as exc:
        status = 401 if exc.code == "unauthenticated" else 403
        raise HTTPException(status_code=status, detail={"code": exc.code, "message": exc.message})


def _task_out(t: dict[str, Any]) -> TaskOut:
    return TaskOut(**{k: t.get(k) for k in TaskOut.model_fields})


@app.exception_handler(HTTPException)
async def http_error(request: Request, exc: HTTPException) -> JSONResponse:
    detail = exc.detail if isinstance(exc.detail, dict) else {"code": "error", "message": str(exc.detail)}
    return JSONResponse(status_code=exc.status_code, content=detail)


@app.get("/health/live", tags=["health"], summary="Liveness probe")
def live() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/health/ready", tags=["health"], summary="Readiness probe")
def ready() -> dict[str, Any]:
    s: Settings = _state["settings"]
    return {"status": "ok", "model": s.model_provider, "store": "postgres" if s.database_url else "memory",
            "concurrency": s.concurrency}


@app.post("/v1/tasks", response_model=TaskOut, tags=["tasks"],
          summary="Submit a claim task. The Idempotency-Key header makes retries safe (200 if it already exists, 201 if new)",
          responses={401: {"model": ErrorOut}, 403: {"model": ErrorOut}})
def enqueue(body: ClaimIn, x_principal: str | None = Header(default=None),
            idempotency_key: str = Header(min_length=8, max_length=80)) -> Any:
    _authorize(queue_tools.ROLES_ENQUEUE, x_principal)
    task, created = _state["queue"].enqueue(x_principal or "", idempotency_key, body.model_dump())
    return JSONResponse(status_code=201 if created else 200, content=_task_out(task).model_dump())


@app.get("/v1/tasks", response_model=list[TaskOut], tags=["tasks"], summary="List tasks, optionally by status",
         responses={403: {"model": ErrorOut}})
def list_tasks(status: str | None = None, x_principal: str | None = Header(default=None)) -> list[TaskOut]:
    _authorize(queue_tools.ROLES_VIEW, x_principal)
    return [_task_out(t) for t in _state["queue"].list(status)]


@app.get("/v1/tasks/{task_id}", response_model=TaskOut, tags=["tasks"], summary="Status of one task",
         responses={403: {"model": ErrorOut}, 404: {"model": ErrorOut}})
def get_task(task_id: str, x_principal: str | None = Header(default=None)) -> TaskOut:
    _authorize(queue_tools.ROLES_VIEW, x_principal)
    task = _state["queue"].get(task_id)
    if task is None:
        raise HTTPException(status_code=404, detail={"code": "not_found", "message": "task not found"})
    return _task_out(task)


@app.get("/v1/queue/stats", response_model=StatsOut, tags=["queue"], summary="Counts by status and pending work",
         responses={403: {"model": ErrorOut}})
def stats(x_principal: str | None = Header(default=None)) -> StatsOut:
    _authorize(queue_tools.ROLES_VIEW, x_principal)
    return StatsOut(**_state["queue"].stats())


@app.post("/v1/workers/run", response_model=RunOut, tags=["workers"],
          summary="Run the workers until the queue is empty, at the configured concurrency",
          responses={403: {"model": ErrorOut}})
def run_workers(x_principal: str | None = Header(default=None)) -> RunOut:
    _authorize(queue_tools.ROLES_OPERATE, x_principal)
    counts = _state["worker"].run_concurrent(_state["settings"].concurrency)
    return RunOut(done=counts["done"], failed=counts["failed"], concurrency=_state["settings"].concurrency)


@app.put("/v1/workers/concurrency", response_model=ConcurrencyOut, tags=["workers"],
         summary="Set the number of worker agents that run at once (platform engineer)",
         responses={403: {"model": ErrorOut}})
def set_concurrency(body: ConcurrencyIn, x_principal: str | None = Header(default=None)) -> ConcurrencyOut:
    _authorize(queue_tools.ROLES_CONFIGURE, x_principal)
    _state["settings"].concurrency = body.concurrency
    return ConcurrencyOut(concurrency=body.concurrency)


@app.get("/v1/dlq", response_model=list[TaskOut], tags=["dead letters"], summary="Tasks that exhausted their retries",
         responses={403: {"model": ErrorOut}})
def dead_letters(x_principal: str | None = Header(default=None)) -> list[TaskOut]:
    _authorize(queue_tools.ROLES_OPERATE, x_principal)
    return [_task_out(t) for t in _state["queue"].list("dead")]


@app.post("/v1/dlq/{task_id}/replay", response_model=TaskOut, tags=["dead letters"],
          summary="Replay one dead-lettered task back onto the queue",
          responses={403: {"model": ErrorOut}, 409: {"model": ErrorOut}})
def replay(task_id: str, x_principal: str | None = Header(default=None)) -> TaskOut:
    _authorize(queue_tools.ROLES_OPERATE, x_principal)
    try:
        return _task_out(_state["queue"].replay_dead(task_id))
    except ValueError as exc:
        raise HTTPException(status_code=409, detail={"code": "not_dead", "message": str(exc)})


@app.post("/v1/drills/burst", response_model=BurstOut, tags=["drills"],
          summary="Enqueue a synthetic burst with injected failures, drain it, and report lost tasks",
          responses={403: {"model": ErrorOut}})
def burst(body: BurstIn, x_principal: str | None = Header(default=None)) -> BurstOut:
    _authorize(queue_tools.ROLES_OPERATE, x_principal)
    prefix = f"burst-{_state['clock'].now():.0f}-{body.count}"
    keys = []
    for i, claim in enumerate(synthetic_claims(body.count), start=1):
        key = f"{prefix}-{i}"
        keys.append(key)
        _state["queue"].enqueue(x_principal or "", key, {**claim})
    report = _state["worker"].drain()
    wanted = set(keys)
    tasks = [t for t in _state["queue"].list() if t["idempotency_key"] in wanted]
    completed = sum(t["status"] == "done" for t in tasks)
    dead = sum(t["status"] == "dead" for t in tasks)
    return BurstOut(enqueued=len(keys), completed=completed, dead=dead, lost=len(keys) - completed - dead,
                    failed_attempts=report.failed_attempts, sim_seconds=round(report.sim_seconds, 1),
                    within_30_minutes=report.sim_seconds <= 1800)
