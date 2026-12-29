# Architecture: Distributed Agent Execution with Queues

This diagram shows the FastAPI routes in `app/main.py` and the MCP server in `app/mcp_server.py`, which share one runtime with the same `TaskQueue` and store in `app/tools.py`. The `WorkerAgent` in `app/agent.py` claims tasks from that queue and runs the summariser in `app/llm.py`, and `process_claim` stores each side effect once per idempotency key. The queue is an in-process heap with the store as its persistence, so it is not a distributed broker; the SQS, Lambda and DynamoDB services named in the README are not called.

```mermaid
flowchart LR
    Client["HTTP client (X-Principal, Idempotency-Key)"] --> API["app/main.py FastAPI routes"]
    MCPHost["MCP host (stdio)"] --> MCP["app/mcp_server.py FastMCP tools"]
    API --> Queue["app/tools.py TaskQueue (heap, leases, idempotency index)"]
    MCP --> Queue
    API --> Worker["app/agent.py WorkerAgent"]
    Worker --> Queue
    Worker --> Process["app/tools.py process_claim and mask_pii"]
    Process --> Model["app/llm.py ClaimModel (OfflineModel or BedrockModel)"]
    Queue --> Store["app/store.py Store (PostgreSQL or memory)"]
    Process --> Store
    Seed["app/seed.py synthetic claims"] --> Store
```
