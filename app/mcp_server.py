"""MCP server exposing the queue tools (Model Context Protocol, official Python SDK / FastMCP).

Run over stdio for an MCP client:  python -m app.mcp_server
The caller is identified by `principal_id`, set by the MCP host from its verified session.
"""

from __future__ import annotations

from typing import Any

from mcp.server.fastmcp import FastMCP

from app import tools as queue_tools
from app.config import get_settings
from app.store import build_store

mcp = FastMCP("distributed-queue")
_state: dict[str, Any] = {}


def bind_runtime(runtime: dict[str, Any]) -> None:
    """Shares the API's runtime (store, queue, clock) so MCP and REST see one queue."""
    _state.update(runtime)


def _ensure() -> None:
    if "queue" not in _state:
        from app.main import build_runtime

        bind_runtime(build_runtime(build_store(get_settings().database_url), get_settings()))


@mcp.tool(name="queue.enqueue")
def queue_enqueue(principal_id: str, idempotency_key: str, claim_id: str, notes: str) -> dict[str, Any]:
    """Add a claim task with an idempotency key. Ops lead or claims handler."""
    _ensure()
    queue_tools.authorize(_state["store"], principal_id, queue_tools.ROLES_ENQUEUE)
    task, created = _state["queue"].enqueue(principal_id, idempotency_key, {"claim_id": claim_id, "notes": notes, "fail_times": 0})
    return {"task_id": task["id"], "status": task["status"], "created": created}


@mcp.tool(name="queue.status")
def queue_status(principal_id: str) -> dict[str, Any]:
    """Counts by status and pending work. Ops lead, claims handler or platform."""
    _ensure()
    queue_tools.authorize(_state["store"], principal_id, queue_tools.ROLES_VIEW)
    return _state["queue"].stats()


@mcp.tool(name="dlq.replay")
def dlq_replay(principal_id: str, task_id: str) -> dict[str, Any]:
    """Move one dead-lettered task back to the queue. Ops lead only."""
    _ensure()
    queue_tools.authorize(_state["store"], principal_id, queue_tools.ROLES_OPERATE)
    return _state["queue"].replay_dead(task_id)


if __name__ == "__main__":
    mcp.run()
