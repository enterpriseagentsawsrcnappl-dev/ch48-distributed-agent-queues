"""PRD-CH48 acceptance criteria that run offline, on the synthetic claims burst."""

import threading
import time

from app.agent import WorkerAgent
from app.llm import OfflineModel
from app.seed import synthetic_claims
from app.store import MemoryStore
from app.tools import Clock, TaskQueue, process_claim


def _burst(queue, n):
    keys = []
    for i, c in enumerate(synthetic_claims(n), start=1):
        key = f"burst-{i:06d}"
        keys.append(key)
        queue.enqueue("ops-01", key, c)
    return keys


def test_zero_lost_tasks_in_a_5000_task_burst_with_injected_failures(queue, worker):
    keys = _burst(queue, 5000)
    report = worker.drain()
    states = [t["status"] for t in queue.list() if t["idempotency_key"] in set(keys)]
    assert len(states) == 5000
    assert states.count("done") + states.count("dead") == 5000 and report.failed_attempts > 0
    assert queue.stats()["pending"] == 0


def test_no_task_runs_twice_even_after_a_lease_expires_post_side_effect(queue, worker, store, clock):
    queue.enqueue("ops-01", "dedupe-000001", {"claim_id": "CLM-D1", "notes": "n", "fail_times": 0})
    crashed = queue.claim("crashed")
    process_claim(store, crashed, OfflineModel().summarize)     # side effect happens, then the worker dies
    clock.advance_to(61)
    assert queue.reclaim_expired() == 1
    assert worker.drain().completed == 1
    effects = [e for e in store.list("effect") if e["id"] == "dedupe-000001"]
    assert len(effects) == 1                                    # the effect ran exactly once


def test_duplicate_submission_with_the_same_key_is_not_run_twice(queue, worker, store):
    queue.enqueue("ops-01", "dupe-0000001", {"claim_id": "CLM-9", "notes": "n", "fail_times": 0})
    queue.enqueue("ops-01", "dupe-0000001", {"claim_id": "CLM-9", "notes": "n", "fail_times": 0})
    worker.drain()
    assert len(store.list("effect")) == 1 and len(queue.list()) == 1


def test_dlq_replay_succeeds_once_the_fault_is_fixed(queue, worker, store):
    task, _ = queue.enqueue("ops-01", "replay-000001", {"claim_id": "CLM-R", "notes": "n", "fail_times": 99})
    worker.drain()
    dead = queue.get(task["id"])
    assert dead["status"] == "dead"
    store.put("task", {**dead, "payload": {**dead["payload"], "fail_times": 0}})   # the transient fault is fixed
    queue.replay_dead(task["id"])
    worker.drain()
    assert queue.get(task["id"])["status"] == "done"


def test_queue_drains_a_5000_task_burst_within_30_minutes(queue, worker):
    _burst(queue, 5000)
    assert worker.drain().sim_seconds <= 30 * 60


def test_concurrency_limit_is_never_exceeded_and_nothing_is_lost():
    class Counting(OfflineModel):
        def __init__(self):
            self.lock = threading.Lock()
            self.now = 0
            self.peak = 0

        def summarize(self, text):
            with self.lock:
                self.now += 1
                self.peak = max(self.peak, self.now)
            time.sleep(0.001)                       # hold the slot so overlapping calls are observed
            with self.lock:
                self.now -= 1
            return super().summarize(text)

    store = MemoryStore()
    clock = Clock(0.0)
    queue = TaskQueue(store, clock, max_retries=5, base_s=0.0, cap_s=0.0, lease_s=60.0)
    model = Counting()
    for i, c in enumerate(synthetic_claims(300), start=1):
        queue.enqueue("ops-01", f"conc-{i:06d}", c)
    counts = WorkerAgent(queue, store, model, clock).run_concurrent(concurrency=4)
    assert 1 < model.peak <= 4                  # really concurrent, and never above the limit
    assert counts["done"] + queue.stats()["counts"].get("dead", 0) == 300
