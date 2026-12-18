import asyncio

from champion.research.mcp import ResearchMCPDispatcher


class FakeResearchService:
    async def get_price_history(self, **arguments):
        return {"rows": [{"symbol": arguments["symbol"]}], "lineage": "fake"}


def dispatch(dispatcher, name, arguments):
    return asyncio.run(dispatcher.dispatch(name, arguments))


def test_tool_definitions_are_strict_and_bounded():
    tools = ResearchMCPDispatcher.list_tools()
    assert tools
    for tool in tools:
        schema = tool["inputSchema"]
        assert schema["additionalProperties"] is False
        assert schema["required"]
    price = next(tool for tool in tools if tool["name"] == "get_price_history")
    assert price["inputSchema"]["properties"]["limit"]["maximum"] == 1000


def test_dispatcher_calls_service_without_database_or_sql_surface():
    result = dispatch(
        ResearchMCPDispatcher(FakeResearchService()),
        "get_price_history",
        {"symbol": "INFY", "start_date": "2026-01-01", "end_date": "2026-01-10", "limit": 10},
    )
    assert result["ok"] is True
    assert result["result"]["rows"][0]["symbol"] == "INFY"


def test_dispatcher_rejects_unknown_fields_and_unbounded_ranges():
    dispatcher = ResearchMCPDispatcher(FakeResearchService())
    unknown = dispatch(
        dispatcher,
        "get_price_history",
        {"symbol": "INFY", "start_date": "2026-01-01", "end_date": "2026-01-02", "sql": "select 1"},
    )
    too_wide = dispatch(
        dispatcher,
        "get_price_history",
        {"symbol": "INFY", "start_date": "2010-01-01", "end_date": "2026-01-02"},
    )
    assert unknown["error"]["code"] == "invalid_arguments"
    assert too_wide["error"]["code"] == "invalid_arguments"
