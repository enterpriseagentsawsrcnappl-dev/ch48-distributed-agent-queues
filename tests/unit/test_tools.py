import pytest

from app.tools import AccessDenied, authorize, backoff_seconds, mask_pii


def test_backoff_doubles_and_is_capped():
    assert [backoff_seconds(n, 2.0, 300.0) for n in range(1, 6)] == [2.0, 4.0, 8.0, 16.0, 32.0]
    assert backoff_seconds(20, 2.0, 300.0) == 300.0


def test_enqueue_with_the_same_key_creates_one_task(queue):
    first, created = queue.enqueue("ops-01", "key-000001", {"claim_id": "CLM-1", "notes": "n"})
    second, created_again = queue.enqueue("ops-01", "key-000001", {"claim_id": "CLM-1", "notes": "n"})
    assert created and not created_again and first["id"] == second["id"]
    assert len(queue.list()) == 1


def test_claim_leases_the_task_and_counts_the_attempt(queue):
    queue.enqueue("ops-01", "key-000002", {"claim_id": "CLM-2", "notes": "n"})
    task = queue.claim("w-1")
    assert task["status"] == "running" and task["attempts"] == 1 and task["lease_until"] == 60.0
    assert queue.claim("w-2") is None


def test_failure_is_retried_with_backoff_then_dead_lettered(queue, clock):
    task, _ = queue.enqueue("ops-01", "key-000003", {"claim_id": "CLM-3", "notes": "n"})
    for expected_delay in (2.0, 4.0, 8.0, 16.0, 32.0):
        claimed = queue.claim("w")
        clock.advance_to(clock.now() + 1000)
        retried = queue.fail(claimed["id"], "boom")
        assert retried["status"] == "queued"
        clock.advance_to(retried["visible_at"])
    last = queue.claim("w")
    dead = queue.fail(last["id"], "boom")
    assert dead["status"] == "dead" and dead["attempts"] == 6


def test_expired_lease_is_reclaimed(queue, clock):
    queue.enqueue("ops-01", "key-000004", {"claim_id": "CLM-4", "notes": "n"})
    queue.claim("crashed-worker")
    clock.advance_to(61)
    assert queue.reclaim_expired() == 1
    assert queue.claim("w-2") is not None


def test_replay_moves_a_dead_task_back_and_refuses_live_ones(queue, clock):
    live, _ = queue.enqueue("ops-01", "key-000005", {"claim_id": "CLM-5", "notes": "n"})
    with pytest.raises(ValueError):
        queue.replay_dead(live["id"])
    for _ in range(6):
        claimed = queue.claim("w")
        queue.fail(claimed["id"], "boom")
        clock.advance_to(clock.now() + 1000)
    dead = queue.list("dead")[0]
    replayed = queue.replay_dead(dead["id"])
    assert replayed["status"] == "queued" and replayed["attempts"] == 0


def test_emails_and_phone_numbers_are_masked():
    masked = mask_pii("Contact jane.doe@example.com or 555-010-1234 about the claim.")
    assert "jane.doe@example.com" not in masked and "555-010-1234" not in masked


def test_principals_outside_the_roles_are_denied(store):
    with pytest.raises(AccessDenied) as e:
        authorize(store, "handler-01", {"ops_lead"})
    assert e.value.code == "forbidden"
    with pytest.raises(AccessDenied) as u:
        authorize(store, None, {"ops_lead"})
    assert u.value.code == "unauthenticated"
