"""Minimal stdio MCP server (JSON-RPC 2.0, newline-delimited) for local use.

Run:  python -m champion.research.mcp.server
Register with Claude Code:  claude mcp add champion-research -- python -m champion.research.mcp.server
"""

from __future__ import annotations

import asyncio
import json
import sys
from typing import Any

from champion.research.mcp.adapter import RepositoryResearchAdapter
from champion.research.mcp.dispatcher import ResearchMCPDispatcher

PROTOCOL_VERSION = "2024-11-05"


async def handle(dispatcher: ResearchMCPDispatcher, msg: dict[str, Any]) -> dict[str, Any] | None:
    method, mid = msg.get("method"), msg.get("id")
    if mid is None:  # notification
        return None
    if method == "initialize":
        result: dict[str, Any] = {
            "protocolVersion": PROTOCOL_VERSION,
            "capabilities": {"tools": {}},
            "serverInfo": {"name": "champion-research", "version": "0.1.0"},
        }
    elif method == "tools/list":
        result = {"tools": dispatcher.list_tools()}
    elif method == "tools/call":
        params = msg.get("params") or {}
        out = await dispatcher.dispatch(params.get("name", ""), params.get("arguments"))
        result = {
            "content": [{"type": "text", "text": json.dumps(out, default=str)}],
            "isError": not out.get("ok", False),
        }
    elif method == "ping":
        result = {}
    else:
        return {
            "jsonrpc": "2.0",
            "id": mid,
            "error": {"code": -32601, "message": "Method not found"},
        }
    return {"jsonrpc": "2.0", "id": mid, "result": result}


def build_dispatcher() -> ResearchMCPDispatcher:
    import clickhouse_connect

    from champion.api.config import get_api_settings
    from champion.research.repositories.clickhouse import ClickHouseResearchRepository

    s = get_api_settings()
    client = clickhouse_connect.get_client(
        host=s.clickhouse_host,
        port=s.clickhouse_port,
        username=s.clickhouse_user,
        password=s.clickhouse_password,
        database=s.clickhouse_database,
        settings={"readonly": 1},
    )
    repo = ClickHouseResearchRepository(client, database=s.clickhouse_database)
    return ResearchMCPDispatcher(RepositoryResearchAdapter(repo))


async def serve(dispatcher: ResearchMCPDispatcher) -> None:
    loop = asyncio.get_running_loop()
    while True:
        line = await loop.run_in_executor(None, sys.stdin.readline)
        if not line:
            return
        try:
            reply = await handle(dispatcher, json.loads(line))
        except json.JSONDecodeError:
            reply = {
                "jsonrpc": "2.0",
                "id": None,
                "error": {"code": -32700, "message": "Parse error"},
            }
        if reply is not None:
            sys.stdout.write(json.dumps(reply, default=str) + "\n")
            sys.stdout.flush()


if __name__ == "__main__":
    asyncio.run(serve(build_dispatcher()))
