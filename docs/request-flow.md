# Request Flow: Task Submission and Worker Run

This sequence follows two calls. A submission to `POST /v1/tasks` with an `Idempotency-Key` header is stored once per key, so a duplicate gets the existing task with 200 and no second run. A worker run at `POST /v1/workers/run` claims each visible task under a lease, runs the summariser once per key, and completes the task or hands it back with backoff. Callers without the required role get 403 before any task is read or changed.

```mermaid
sequenceDiagram
    participant Client as HTTP client
    participant API as app/main.py
    participant Queue as TaskQueue
    participant Worker as WorkerAgent
    participant Model as ClaimModel
    participant Store as Store
    Client->>API: POST /v1/tasks (X-Principal, Idempotency-Key)
    API->>Queue: authorize enqueue role, enqueue(principal, key, payload)
    alt key already seen
        Queue-->>API: existing task
        API-->>Client: 200 duplicate
    else new key
        Queue->>Store: put task record with status queued
        API-->>Client: 201 queued
    end
    Client->>API: POST /v1/workers/run (ops_lead)
    API->>Worker: run_concurrent(concurrency)
    loop until queue is empty
        Worker->>Queue: claim(worker_id), lease the task
        alt process succeeds
            Worker->>Store: process_claim, effect stored once per key
            Worker->>Model: summarize(masked text)
            Worker->>Queue: complete(task, result)
        else error
            Worker->>Queue: fail(task, error)
            Queue->>Store: queued with backoff, or dead after 5 retries
        end
    end
    API-->>Client: 200 RunOut (done, failed, concurrency)
```
