import asyncio
from datetime import date
from uuid import uuid4

from champion.research.contracts import ResearchEnvelope, ResearchMeta
from champion.research.mcp.adapter import RepositoryResearchAdapter
from champion.research.mcp.dispatcher import ResearchMCPDispatcher
from champion.research.mcp.server import handle


class FakeRepo:
    def __init__(self):
        self.calls = []

    def _env(self, data):
        return ResearchEnvelope(
            data=data, meta=ResearchMeta(request_id=uuid4(), result_count=len(data))
        )

    def get_prices(self, symbol, **kw):
        self.calls.append(("prices", symbol, kw))
        return self._env([{"symbol": symbol, "trade_date": date(2026, 1, 2)}])

    def get_financials(self, symbol, **kw):
        return self._env([{"symbol": symbol, "revenue": 1.0}])


def _d():
    repo = FakeRepo()
    return repo, ResearchMCPDispatcher(RepositoryResearchAdapter(repo))


def test_tools_list_and_initialize():
    _, d = _d()
    assert asyncio.run(handle(d, {"jsonrpc": "2.0", "id": 1, "method": "initialize"}))["result"][
        "capabilities"
    ]
    tools = asyncio.run(handle(d, {"jsonrpc": "2.0", "id": 2, "method": "tools/list"}))["result"][
        "tools"
    ]
    assert "get_price_history" in {t["name"] for t in tools}


def test_price_call_maps_dates_to_repository():
    repo, d = _d()
    r = asyncio.run(
        handle(
            d,
            {
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {
                    "name": "get_price_history",
                    "arguments": {
                        "symbol": "INFY",
                        "start_date": "2026-01-01",
                        "end_date": "2026-01-31",
                    },
                },
            },
        )
    )
    assert r["result"]["isError"] is False
    assert repo.calls[0][2]["from_date"] == date(2026, 1, 1)


def test_unimplemented_tool_is_reported_not_faked():
    _, d = _d()
    r = asyncio.run(
        handle(
            d,
            {
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": {"name": "resolve_instrument", "arguments": {"query": "INFY"}},
            },
        )
    )
    assert r["result"]["isError"] is True
