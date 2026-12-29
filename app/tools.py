"""Queue tools: enqueue with an idempotency key, claim with a lease, retry with backoff, dead-letter and replay.

Plain Python; the REST API, the MCP server and the worker agent all call these.
Scheduling state lives in a ready heap (fast claims) and is persisted to the store on every change, so a
restart rebuilds the heap from the store. A lock guards every state change; the handler runs outside it.
"""

from __future__ import annotations

import heapq
import itertools
import re
import threading
from dataclasses import dataclass
from typing import Any, Callable

from app.store import Store

ROLES_ENQUEUE = {"ops_lead", "claims_handler"}
ROLES_VIEW = {"ops_lead", "claims_handler", "platform"}
ROLES_OPERATE = {"ops_lead"}
ROLES_CONFIGURE = {"platform"}
EMAIL_RE = re.compile(r"\b[\w.+-]+@[\w-]+\.[\w.]+\b")
PHONE_RE = re.compile(r"\b\d{3}[-. ]?\d{3}[-. ]?\d{4}\b")


class AccessDenied(Exception):
    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


def authorize(store: Store, principal_id: str | None, roles: set[str]) -> dict[str, Any]:
    principal = store.get("principal", principal_id) if principal_id else None
    if principal is None:
        raise AccessDenied("unauthenticated", "X-Principal header is missing or unknown")
    if principal["role"] not in roles:
        raise AccessDenied("forbidden", f"role '{principal['role']}' may not perform this action")
    return principal


def mask_pii(text: str) -> str:
    """Emails and phone numbers are masked before any stored text or reply."""
    return PHONE_RE.sub("***-***-****", EMAIL_RE.sub("[email masked]", text))


def backoff_seconds(retry: int, base: float, cap: float) -> float:
    """Exponential backoff for the nth retry (1-based), no jitter so runs are reproducible."""
    return min(cap, base * (2 ** (retry - 1)))


class Clock:
    """Simulated time in seconds. Drills and workers advance it; it never reads the wall clock."""

    def __init__(self, now: float = 0.0) -> None:
        self._now = now
        self._lock = threading.Lock()

    def now(self) -> float:
        with self._lock:
            return self._now

    def advance_to(self, t: float) -> None:
        with self._lock:
            self._now = max(self._now, t)


class TaskQueue:
    def __init__(self, store: Store, clock: Clock, max_retries: int, base_s: float, cap_s: float, lease_s: float) -> None:
        self._store = store
        self._clock = clock
        self._max_retries = max_retries
        self._base = base_s
        self._cap = cap_s
        self._lease = lease_s
        self._lock = threading.Lock()
        self._seq = itertools.count()
        self._ready: list[tuple[float, int, str]] = []   # (visible_at, seq, task_id)
        self._leases: dict[str, float] = {}              # running task id -> lease expiry
        for task in store.list("task"):
            if task["status"] == "queued":
                heapq.heappush(self._ready, (task["visible_at"], next(self._seq), task["id"]))
            elif task["status"] == "running" and task["lease_until"] is not None:
                self._leases[task["id"]] = task["lease_until"]

    # -- writes -------------------------------------------------------------------------------
    def enqueue(self, principal: str, key: str, payload: dict[str, Any]) -> tuple[dict[str, Any], bool]:
        """Idempotent: the same key returns the existing task and never creates a second one."""
        with self._lock:
            existing = self._store.get("idempotency", key)
            if existing is not None:
                return self._store.get("task", existing["task_id"]), False
            now = self._clock.now()
            task = self._store.put("task", {"idempotency_key": key, "kind": "summarize_claim",
                                            "payload": payload, "status": "queued", "attempts": 0,
                                            "visible_at": now, "lease_until": None, "result": None,
                                            "last_error": None, "enqueued_by": principal, "enqueued_at": now})
            self._store.put("idempotency", {"id": key, "task_id": task["id"]})
            heapq.heappush(self._ready, (now, next(self._seq), task["id"]))
            return task, True

    def claim(self, worker_id: str) -> dict[str, Any] | None:
        """Takes the next visible task and leases it. Returns None when nothing is visible yet."""
        with self._lock:
            now = self._clock.now()
            while self._ready and self._ready[0][0] <= now:
                _, _, task_id = heapq.heappop(self._ready)
                task = self._store.get("task", task_id)
                if task is None or task["status"] != "queued":
                    continue                        # stale heap entry
                task.update(status="running", attempts=task["attempts"] + 1, lease_until=now + self._lease,
                            worker=worker_id)
                self._leases[task_id] = task["lease_until"]
                return self._store.put("task", task)
            return None

    def complete(self, task_id: str, result: dict[str, Any]) -> dict[str, Any]:
        with self._lock:
            task = self._store.get("task", task_id)
            task.update(status="done", result=result, lease_until=None)
            self._leases.pop(task_id, None)
            return self._store.put("task", task)

    def fail(self, task_id: str, error: str) -> dict[str, Any]:
        """Retry with backoff, or dead-letter when the retry budget is used up. Failures are never silent."""
        with self._lock:
            task = self._store.get("task", task_id)
            task.update(last_error=error[:200], lease_until=None)
            self._leases.pop(task_id, None)
            retries_used = task["attempts"] - 1
            if retries_used >= self._max_retries:
                task["status"] = "dead"
            else:
                task["status"] = "queued"
                task["visible_at"] = self._clock.now() + backoff_seconds(retries_used + 1, self._base, self._cap)
                heapq.heappush(self._ready, (task["visible_at"], next(self._seq), task_id))
            return self._store.put("task", task)

    def reclaim_expired(self) -> int:
        """Requeues running tasks whose lease expired (a worker vanished). Their effects are already guarded."""
        with self._lock:
            now = self._clock.now()
            expired = [tid for tid, until in self._leases.items() if until <= now]
            for task_id in expired:
                del self._leases[task_id]
                task = self._store.get("task", task_id)
                task.update(status="queued", visible_at=now, lease_until=None)
                self._store.put("task", task)
                heapq.heappush(self._ready, (now, next(self._seq), task_id))
            return len(expired)

    def replay_dead(self, task_id: str) -> dict[str, Any]:
        with self._lock:
            task = self._store.get("task", task_id)
            if task is None or task["status"] != "dead":
                raise ValueError("task is not in the dead-letter queue")
            task.update(status="queued", attempts=0, visible_at=self._clock.now(), last_error=None)
            self._leases.pop(task_id, None)
            self._store.put("task", task)
            heapq.heappush(self._ready, (task["visible_at"], next(self._seq), task_id))
            return task

    # -- reads --------------------------------------------------------------------------------
    def get(self, task_id: str) -> dict[str, Any] | None:
        return self._store.get("task", task_id)

    def list(self, status: str | None = None) -> list[dict[str, Any]]:
        return [t for t in self._store.list("task") if status is None or t["status"] == status]

    def stats(self) -> dict[str, Any]:
        counts: dict[str, int] = {}
        for t in self._store.list("task"):
            counts[t["status"]] = counts.get(t["status"], 0) + 1
        return {"counts": counts, "pending": counts.get("queued", 0) + counts.get("running", 0),
                "sim_time_s": self._clock.now()}

    def has_work(self) -> bool:
        return self.stats()["pending"] > 0

    def next_visible_at(self) -> float | None:
        with self._lock:
            return self._ready[0][0] if self._ready else None


def process_claim(store: Store, task: dict[str, Any], summarize: Callable[[str], str]) -> dict[str, Any]:
    """Runs the side effect once per idempotency key. A retried or reclaimed task reuses the stored effect."""
    key = task["idempotency_key"]
    effect = store.get("effect", key)
    if effect is not None:
        return effect["result"]
    text = " ".join(str(task["payload"].get(k, "")) for k in ("claim_id", "notes"))
    result = {"claim_id": task["payload"]["claim_id"], "summary": mask_pii(summarize(mask_pii(text))),
              "decision": None}
    store.put("effect", {"id": key, "result": result})
    return result


@dataclass
class DrainReport:
    completed: int = 0
    failed_attempts: int = 0
    dead: int = 0
    sim_seconds: float = 0.0
