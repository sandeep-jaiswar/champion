"""Application service joining the local research API to read-only storage."""

from __future__ import annotations

from datetime import date
from typing import Any

from champion.research.contracts import (
    CorporateActionRecord,
    IndexRecord,
    IndicatorRecord,
    PriceRecord,
    ResearchPayload,
    ScreenRecord,
)
from champion.research.repositories.clickhouse import ClickHouseResearchRepository


class ClickHouseResearchService:
    """Map governed repository rows into the HTTP/MCP research contract."""

    def __init__(self, repository: ClickHouseResearchRepository) -> None:
        self.repository = repository

    @staticmethod
    def _payload(envelope: Any, data: Any, as_of: Any = None) -> ResearchPayload[Any]:
        return ResearchPayload(
            data=data,
            data_as_of=as_of or envelope.meta.data_as_of,
            truncated=envelope.meta.truncated,
            next_cursor=envelope.meta.next_cursor,
            lineage=envelope.lineage,
            warnings=envelope.warnings,
        )

    @staticmethod
    def _price(row: dict[str, Any]) -> PriceRecord:
        return PriceRecord(
            symbol=row["symbol"],
            trade_date=row["trade_date"],
            open=row.get("open"),
            high=row.get("high"),
            low=row.get("low"),
            close=row.get("close"),
            volume=row.get("volume"),
        )

    def get_price_history(
        self, symbol: str, from_date: date | None, to_date: date | None, limit: int
    ) -> ResearchPayload[list[PriceRecord]]:
        envelope = self.repository.get_prices(
            symbol, from_date=from_date, to_date=to_date, limit=limit
        )
        rows = [self._price(row) for row in envelope.data]
        return self._payload(envelope, rows, as_of=max((r.trade_date for r in rows), default=None))

    def get_latest_price(self, symbol: str) -> ResearchPayload[PriceRecord | None]:
        envelope = self.repository.get_prices(symbol, limit=1)
        row = self._price(envelope.data[0]) if envelope.data else None
        return self._payload(envelope, row, as_of=row.trade_date if row else None)

    def get_indicators(
        self,
        symbol: str,
        name: str,
        period: int,
        from_date: date | None,
        to_date: date | None,
        limit: int,
    ) -> ResearchPayload[list[IndicatorRecord]]:
        envelope = self.repository.get_indicators(
            symbol, indicator=name, period=period, from_date=from_date, to_date=to_date, limit=limit
        )
        rows = [
            IndicatorRecord(
                symbol=r["symbol"],
                trade_date=r["trade_date"],
                name=r["name"],
                period=r["period"],
                value=r["value"],
            )
            for r in envelope.data
        ]
        return self._payload(
            envelope, rows, as_of=max((r.trade_date for r in rows if r.trade_date), default=None)
        )

    def get_corporate_actions(
        self, symbol: str | None, from_date: date | None, to_date: date | None, limit: int
    ) -> ResearchPayload[list[CorporateActionRecord]]:
        envelope = self.repository.get_corporate_actions(
            symbol, from_date=from_date, to_date=to_date, limit=limit
        )
        rows = [
            CorporateActionRecord(
                symbol=row["symbol"],
                ex_date=row.get("ex_date"),
                action_type=row.get("action_type"),
                description=row.get("purpose"),
                amount=row.get("dividend_amount"),
            )
            for row in envelope.data
        ]
        return self._payload(envelope, rows)

    def list_indices(self, limit: int) -> ResearchPayload[list[IndexRecord]]:
        # The repository is row-per-constituent; collapse to distinct index names.
        envelope = self.repository.get_indices(limit=5000)
        names = sorted({row["index_name"] for row in envelope.data})[:limit]
        return self._payload(envelope, [IndexRecord(name=n) for n in names])

    def screen_stocks(
        self, style: str, filters: dict[str, Any], limit: int
    ) -> ResearchPayload[list[ScreenRecord]]:
        envelope = self.repository.screen_stocks(style, filters, limit=limit)
        return self._payload(envelope, [ScreenRecord(**row) for row in envelope.data])

    def get_index_constituents(
        self, index_name: str, limit: int
    ) -> ResearchPayload[list[IndexRecord]]:
        envelope = self.repository.get_indices(index_name=index_name, limit=limit)
        rows = [
            IndexRecord(name=row["index_name"], symbol=row.get("symbol"), weight=row.get("weight"))
            for row in envelope.data
        ]
        return self._payload(envelope, rows)
