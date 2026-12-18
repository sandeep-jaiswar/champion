"""Focused verification for Champion's local research and MCP slice."""

import asyncio
from pathlib import Path
from uuid import UUID

import pytest
from champion.research.contracts import ResearchEnvelope, ResearchMeta
from champion.research.mcp.dispatcher import ResearchMCPDispatcher
from champion.research.mcp.schemas import MAX_DATE_SPAN_DAYS, MAX_ROWS, TOOL_DEFINITIONS
from champion.research.repositories.clickhouse import ClickHouseResearchRepository
from pydantic import ValidationError

PROJECT_ROOT = Path(__file__).resolve().parents[3]


class RecordingService:
    async def get_price_history(self, **arguments):
        return arguments


class RecordingClient:
    def __init__(self) -> None:
        self.query_text = ""
        self.parameters = {}

    def query(self, query, parameters=None):
        self.query_text = query
        self.parameters = parameters or {}
        return type("QueryResult", (), {"result_rows": []})()


def test_research_contract_is_versioned_and_reproducible() -> None:
    envelope = ResearchEnvelope[dict](
        data={"symbol": "INFY"},
        meta={"request_id": "00000000-0000-0000-0000-000000000001", "result_count": 1},
    )

    assert isinstance(envelope.meta.request_id, UUID)
    assert envelope.meta.schema_version == "research.v1"
    assert envelope.meta.result_count == 1
    assert envelope.lineage == []


def test_mcp_tool_catalog_is_read_only_and_strictly_schema_bound() -> None:
    names = [tool["name"] for tool in TOOL_DEFINITIONS]

    assert names
    assert all(name.startswith(("get_", "resolve_", "screen_")) for name in names)
    assert not any(name.startswith(("create_", "update_", "delete_", "run_")) for name in names)
    assert all(tool["inputSchema"]["additionalProperties"] is False for tool in TOOL_DEFINITIONS)


def test_mcp_rejects_unknown_tools_unknown_fields_and_raw_sql() -> None:
    dispatcher = ResearchMCPDispatcher(RecordingService())

    unknown_tool = asyncio.run(dispatcher.dispatch("execute_sql", {"sql": "SELECT 1"}))
    unknown_field = asyncio.run(
        dispatcher.dispatch("get_price_history", {"symbol": "INFY", "sql": "SELECT 1"})
    )

    assert unknown_tool["error"]["code"] == "unknown_tool"
    assert unknown_field["error"]["code"] == "invalid_arguments"


def test_mcp_enforces_row_and_date_bounds_before_service_dispatch() -> None:
    dispatcher = ResearchMCPDispatcher(RecordingService())
    valid = {"symbol": "INFY", "start_date": "2026-01-01", "end_date": "2026-01-02", "limit": 1}

    assert asyncio.run(dispatcher.dispatch("get_price_history", valid))["ok"] is True
    assert (
        asyncio.run(dispatcher.dispatch("get_price_history", {**valid, "limit": MAX_ROWS + 1}))[
            "error"
        ]["code"]
        == "invalid_arguments"
    )
    assert (
        asyncio.run(
            dispatcher.dispatch("get_price_history", {**valid, "start_date": "2026-01-03"})
        )["error"]["code"]
        == "invalid_arguments"
    )
    too_long = {**valid, "end_date": "2036-01-03"}
    assert (
        asyncio.run(dispatcher.dispatch("get_price_history", too_long))["error"]["code"]
        == "invalid_arguments"
    )
    assert MAX_DATE_SPAN_DAYS > 0


def test_clickhouse_repository_allowlists_tables_and_parameterizes_values() -> None:
    client = RecordingClient()
    repository = ClickHouseResearchRepository(client)

    repository.get_prices("INFY' OR 1=1 --", limit=1)

    assert "normalized_equity_ohlc" in client.query_text
    assert "INFY' OR 1=1 --" not in client.query_text
    assert client.parameters["symbol"] == "INFY' OR 1=1 --"
    assert "{symbol:String}" in client.query_text

    with pytest.raises(ValueError):
        ClickHouseResearchRepository(client, database="champion; DROP TABLE secrets")


def test_repository_metadata_declares_read_only_and_bounded_access() -> None:
    metadata = ClickHouseResearchRepository(RecordingClient()).get_metadata()

    assert metadata.data["read_only"] is True
    assert metadata.data["arbitrary_sql"] is False
    assert metadata.data["parameterized_values"] is True
    assert metadata.data["max_limit"] >= MAX_ROWS
    assert metadata.lineage[0].dataset == "research_repository_metadata"


def test_contract_rejects_negative_counts_and_unknown_fields() -> None:
    with pytest.raises(ValidationError):
        ResearchMeta(request_id="00000000-0000-0000-0000-000000000001", result_count=-1)
    with pytest.raises(ValidationError):
        ResearchMeta(request_id="00000000-0000-0000-0000-000000000001", unexpected_query="SELECT 1")


def test_local_api_defaults_and_discovery_route_are_loopback_and_get_only() -> None:
    config_source = (PROJECT_ROOT / "src/champion/api/config.py").read_text()
    router_source = (PROJECT_ROOT / "src/champion/api/routers/research.py").read_text()

    assert 'host: str = Field(default="127.0.0.1"' in config_source
    assert '@router.get("/capabilities"' in router_source
    assert "verify_token" not in router_source
