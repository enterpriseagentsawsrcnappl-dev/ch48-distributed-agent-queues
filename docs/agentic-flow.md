# Agentic Flow: Task Lifecycle and Worker Loop

This state diagram shows the states of one task as the `TaskQueue` in `app/tools.py` and the `WorkerAgent` in `app/agent.py` move it. A task is queued, claimed under a lease, then completed, handed back with backoff after a failure, or moved to dead after the retry budget is used up. The worker never sets a decision, and a dead task returns to queued only through the replay tool.

```mermaid
stateDiagram-v2
    [*] --> queued: enqueue with idempotency key
    queued --> running: claim with lease
    running --> done: complete, result stored
    running --> queued: fail, retry after backoff
    running --> dead: fail after max retries
    running --> queued: lease expired, reclaim
    dead --> queued: DLQ replay
    done --> [*]
```
