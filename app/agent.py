"""Worker agent: takes one task at a time from the queue, summarises the claim note, writes the result.

A plain worker loop (no approval gate, so no LangGraph). The agent never decides a claim: `decision` is
always None (claim decisions are out of scope for this project). A failing task is handed back to the queue
with backoff; after the retry budget it moves to the dead-letter queue.
"""

from __future__ import annotations

import threading
from concurrent.futures import ThreadPoolExecutor

from app.llm import ClaimModel
from app.store import Store
from app.tools import Clock, DrainReport, TaskQueue, process_claim


class WorkerAgent:
    def __init__(self, queue: TaskQueue, store: Store, model: ClaimModel, clock: Clock) -> None:
        self._queue = queue
        self._store = store
        self._model = model
        self._clock = clock

    def step(self, worker_id: str) -> str | None:
        """Process one visible task. Returns 'done', 'failed', or None when nothing is visible."""
        task = self._queue.claim(worker_id)
        if task is None:
            return None
        try:
            if task["attempts"] <= task["payload"].get("fail_times", 0):   # injected transient failure
                raise RuntimeError("injected transient failure")
            result = process_claim(self._store, task, self._model.summarize)
        except Exception as exc:
            self._queue.fail(task["id"], f"{type(exc).__name__}: {exc}")
            return "failed"
        self._queue.complete(task["id"], result)
        return "done"

    def drain(self, worker_id: str = "w-1") -> DrainReport:
        """Single-threaded run in simulated time: advances the clock to the next retry instead of sleeping."""
        report = DrainReport()
        start = self._clock.now()
        while True:
            self._queue.reclaim_expired()
            outcome = self.step(worker_id)
            if outcome == "done":
                report.completed += 1
            elif outcome == "failed":
                report.failed_attempts += 1
            elif self._queue.has_work():
                nxt = self._queue.next_visible_at()
                self._clock.advance_to(nxt if nxt is not None else self._clock.now() + 1)
            else:
                break
        report.dead = self._queue.stats()["counts"].get("dead", 0)
        report.sim_seconds = self._clock.now() - start
        return report

    def run_concurrent(self, concurrency: int) -> dict[str, int]:
        """Several workers at once. Each worker claims under the queue lock; handlers run in parallel."""
        lock = threading.Lock()
        counts = {"done": 0, "failed": 0}

        def loop(n: int) -> None:
            while True:
                outcome = self.step(f"w-{n}")
                if outcome is None:
                    if not self._queue.has_work():
                        return
                    self._queue.reclaim_expired()
                    continue
                with lock:
                    counts[outcome] += 1

        with ThreadPoolExecutor(max_workers=concurrency) as pool:
            for n in range(concurrency):
                pool.submit(loop, n)
        return counts

