from datetime import date

import pytest
from champion.api.routers.research import (
    get_corporate_actions,
    get_index_constituents,
    get_indicators,
    get_latest_price,
    get_price_history,
    get_research_capabilities,
    list_indices,
)
from champion.research.contracts import IndexRecord, PriceRecord, ResearchPayload
from fastapi import HTTPException


class FakeResearchService:
    def __init__(self) -> None:
        self.calls: list[tuple[str, tuple[object, ...]]] = []

    async def get_price_history(self, symbol, from_date, to_date, limit):
        self.calls.append(("prices", (symbol, from_date, to_date, limit)))
        return ResearchPayload(
            data=[PriceRecord(symbol=symbol, trade_date=date(2026, 1, 2), close=101)]
        )

    async def get_latest_price(self, symbol):
        self.calls.append(("latest", (symbol,)))
        return ResearchPayload(
            data=PriceRecord(symbol=symbol, trade_date=date(2026, 1, 2), close=101)
        )

    async def get_indicators(self, *args):
        self.calls.append(("indicators", args))
        return ResearchPayload(data=[])

    async def get_corporate_actions(self, *args):
        self.calls.append(("actions", args))
        return ResearchPayload(data=[])

    async def list_indices(self, limit):
        self.calls.append(("indices", (limit,)))
        return ResearchPayload(data=[IndexRecord(name="NIFTY50")])

    async def get_index_constituents(self, index_name, limit):
        self.calls.append(("constituents", (index_name, limit)))
        return ResearchPayload(data=[IndexRecord(name=index_name, symbol="INFY")])


@pytest.mark.asyncio
async def test_capabilities_are_local_read_only_contract() -> None:
    result = await get_research_capabilities()
    assert result.data["read_only"] is True
    assert result.data["arbitrary_sql"] is False
    assert result.data["authentication"] == "local_single_user"


@pytest.mark.asyncio
async def test_price_history_delegates_with_normalized_symbol_and_bounds() -> None:
    service = FakeResearchService()
    result = await get_price_history(" infy ", date(2026, 1, 1), date(2026, 1, 3), 50, service)
    assert result.data[0].symbol == "INFY"
    assert service.calls == [("prices", ("INFY", date(2026, 1, 1), date(2026, 1, 3), 50))]


@pytest.mark.asyncio
async def test_all_remaining_read_only_routes_use_service() -> None:
    service = FakeResearchService()
    assert (await get_latest_price("tcs", service)).data.close == 101
    assert (await get_indicators("tcs", "RSI", 14, None, None, 10, service)).data == []
    assert (await get_corporate_actions("tcs", None, None, 10, service)).data == []
    assert (await list_indices(10, service)).data[0].name == "NIFTY50"
    assert (await get_index_constituents("nifty50", 10, service)).data[0].symbol == "INFY"
    assert [call[0] for call in service.calls] == [
        "latest",
        "indicators",
        "actions",
        "indices",
        "constituents",
    ]


@pytest.mark.asyncio
async def test_invalid_ranges_are_rejected_before_service_call() -> None:
    service = FakeResearchService()
    with pytest.raises(HTTPException, match="on or before"):
        await get_price_history("INFY", date(2026, 2, 1), date(2026, 1, 1), 10, service)
    with pytest.raises(HTTPException, match="exceeds"):
        await get_price_history("INFY", date(2010, 1, 1), date(2026, 1, 1), 10, service)


@pytest.mark.asyncio
async def test_unsupported_indicator_is_a_422_not_a_500() -> None:
    class Rejecting(FakeResearchService):
        async def get_indicators(self, *args, **kwargs):
            raise ValueError("indicator and period are not supported by the feature projection")

    with pytest.raises(HTTPException) as exc:
        await get_indicators("INFY", "rsi", 99, None, None, 10, Rejecting())
    assert exc.value.status_code == 422
