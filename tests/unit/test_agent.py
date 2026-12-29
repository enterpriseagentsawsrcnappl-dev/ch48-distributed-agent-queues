from app.tools import mask_pii


def _enqueue(queue, key, notes="Hail damage to windscreen. Contact a@example.com", fail_times=0):
    return queue.enqueue("ops-01", key, {"claim_id": f"CLM-{key}", "notes": notes, "fail_times": fail_times})[0]


def test_worker_summarises_a_claim_and_never_decides_it(queue, worker, store):
    task = _enqueue(queue, "agent-000001")
    assert worker.step("w-1") == "done"
    result = queue.get(task["id"])["result"]
    assert result["decision"] is None and result["summary"].startswith("Summary:")
    assert "a@example.com" not in result["summary"]


def test_injected_transient_failure_is_retried_and_then_succeeds(queue, worker, clock):
    task = _enqueue(queue, "agent-000002", fail_times=1)
    assert worker.step("w-1") == "failed"
    assert queue.get(task["id"])["status"] == "queued"
    clock.advance_to(queue.get(task["id"])["visible_at"])
    assert worker.step("w-1") == "done"


def test_drain_empties_the_queue_in_simulated_time(queue, worker):
    for i in range(20):
        _enqueue(queue, f"agent-{i:06d}", fail_times=1 if i % 4 == 0 else 0)
    report = worker.drain()
    assert report.completed == 20 and report.dead == 0 and report.sim_seconds >= 2.0
    assert queue.stats()["pending"] == 0


def test_a_persistent_failure_ends_in_the_dead_letter_queue(queue, worker):
    task = _enqueue(queue, "agent-000100", fail_times=99)
    worker.drain()
    assert queue.get(task["id"])["status"] == "dead"


def test_mask_pii_keeps_non_personal_text():
    assert mask_pii("Policy P-123 hail claim") == "Policy P-123 hail claim"
