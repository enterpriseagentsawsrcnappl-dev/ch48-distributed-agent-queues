OPS = {"X-Principal": "ops-01"}
HANDLER = {"X-Principal": "handler-01"}
PLATFORM = {"X-Principal": "platform-01"}


def _key(n):
    return {"Idempotency-Key": f"api-key-{n:06d}"}


def test_health_live(client):
    assert client.get("/health/live").json() == {"status": "ok"}


def test_submit_is_201_then_200_for_the_same_key(client):
    body = {"claim_id": "CLM-API-1", "notes": "Hail damage."}
    first = client.post("/v1/tasks", json=body, headers={**HANDLER, **_key(1)})
    again = client.post("/v1/tasks", json=body, headers={**HANDLER, **_key(1)})
    assert first.status_code == 201 and again.status_code == 200 and first.json()["id"] == again.json()["id"]


def test_submit_without_idempotency_key_is_rejected(client):
    assert client.post("/v1/tasks", json={"claim_id": "CLM-X1", "notes": "n"}, headers=HANDLER).status_code == 422


def test_task_status_and_not_found(client):
    created = client.post("/v1/tasks", json={"claim_id": "CLM-API-2", "notes": "n"}, headers={**HANDLER, **_key(2)}).json()
    assert client.get(f"/v1/tasks/{created['id']}", headers=HANDLER).json()["status"] == "queued"
    assert client.get("/v1/tasks/missing", headers=HANDLER).status_code == 404


def test_claims_handler_cannot_replay_or_run_drills(client):
    assert client.post("/v1/drills/burst", json={"count": 5}, headers=HANDLER).status_code == 403
    assert client.post("/v1/dlq/any/replay", headers=HANDLER).status_code == 403


def test_platform_sets_concurrency_but_ops_cannot(client):
    assert client.put("/v1/workers/concurrency", json={"concurrency": 8}, headers=PLATFORM).json()["concurrency"] == 8
    assert client.put("/v1/workers/concurrency", json={"concurrency": 8}, headers=OPS).status_code == 403


def test_burst_drill_reports_zero_lost_tasks(client):
    r = client.post("/v1/drills/burst", json={"count": 200}, headers=OPS)
    body = r.json()
    assert r.status_code == 200 and body["lost"] == 0 and body["within_30_minutes"] is True


def test_replay_of_a_live_task_is_a_conflict(client):
    created = client.post("/v1/tasks", json={"claim_id": "CLM-API-3", "notes": "n"}, headers={**HANDLER, **_key(3)}).json()
    assert client.post(f"/v1/dlq/{created['id']}/replay", headers=OPS).status_code == 409


def test_openapi_documents_every_route(client):
    spec = client.get("/openapi.json").json()
    for path in ("/v1/tasks", "/v1/tasks/{task_id}", "/v1/queue/stats", "/v1/workers/run", "/v1/dlq", "/v1/drills/burst"):
        assert path in spec["paths"]
        assert "summary" in next(iter(spec["paths"][path].values()))
