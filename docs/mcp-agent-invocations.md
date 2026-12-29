# MCP and Agent Invocations

This sequence shows how an MCP host calls the three tools in `app/mcp_server.py`. Each tool checks its role with `authorize` in `app/tools.py` before it touches the queue, so `queue.enqueue` is limited to the ops lead and claims handler, `queue.status` also allows the platform role, and `dlq.replay` is limited to the ops lead. The MCP tools share the REST runtime, so a task enqueued over MCP is claimed by the same workers.

```mermaid
sequenceDiagram
    participant Host as "MCP host"
    participant Srv as "app/mcp_server.py FastMCP"
    participant Tools as "app/tools.py"
    participant Queue as "TaskQueue"
    participant Store as "Store"
    Host->>Srv: queue.enqueue (principal_id, idempotency_key, claim_id, notes)
    Srv->>Tools: authorize(principal, ops_lead or claims_handler)
    alt role not allowed
        Tools-->>Srv: AccessDenied
        Srv-->>Host: tool error
    else allowed
        Srv->>Queue: enqueue(principal, key, payload)
        Queue->>Store: task record
        Srv-->>Host: task_id, status and created flag
    end
    Host->>Srv: queue.status (principal_id)
    Srv->>Tools: authorize(principal, view roles)
    Srv->>Queue: stats()
    Srv-->>Host: counts and pending work
    Host->>Srv: dlq.replay (principal_id, task_id)
    Srv->>Tools: authorize(principal, ops_lead)
    Srv->>Queue: replay_dead(task_id)
    Queue->>Store: task back to queued
    Srv-->>Host: replayed task
```
