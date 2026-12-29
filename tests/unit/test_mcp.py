import asyncio

from app import mcp_server
from app.config import Settings
from app.main import build_runtime
from app.store import MemoryStore


def _bind():
    mcp_server.bind_runtime(build_runtime(MemoryStore(), Settings()))


def test_mcp_server_exposes_three_queue_tools():
    names = {t.name for t in asyncio.run(mcp_server.mcp.list_tools())}
    assert names == {"queue.enqueue", "queue.status", "dlq.replay"}


def test_mcp_enqueue_then_status():
    _bind()
    out = asyncio.run(mcp_server.mcp.call_tool("queue.enqueue", {"principal_id": "handler-01", "idempotency_key": "mcp-key-0001",
                                                                 "claim_id": "CLM-MCP", "notes": "hail"}))
    assert "queued" in str(out)
    assert "pending" in str(asyncio.run(mcp_server.mcp.call_tool("queue.status", {"principal_id": "ops-01"})))
