"""Stable contracts for the local, read-only research gateway.

The contracts describe data at the service boundary. Database adapters and
model providers belong behind the service protocol, not in the HTTP router.
"""

from __future__ import annotations

from datetime import date, datetime
from typing import Any, Generic, Protocol, TypeVar
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

T = TypeVar("T")


class ResearchMeta(BaseModel):
    model_config = ConfigDict(extra="forbid")

    request_id: UUID
    schema_version: str = "research.v1"
    data_as_of: date | datetime | None = None
    result_count: int = Field(default=0, ge=0)
    truncated: bool = False
    next_cursor: str | None = None


class ResearchLineage(BaseModel):
    model_config = ConfigDict(extra="forbid")

    source: str
    dataset: str
    dataset_version: str | None = None
    source_ref: str | None = None
    snapshot_id: str | None = None
    retrieved_at: datetime
    quality_status: str = "unknown"
    limitations: list[str] = Field(default_factory=list)


class ResearchWarning(BaseModel):
    model_config = ConfigDict(extra="forbid")

    code: str
    message: str
    severity: str = "warning"


class PriceRecord(BaseModel):
    model_config = ConfigDict(extra="forbid")

    symbol: str
    trade_date: date
    open: float | None = None
    high: float | None = None
    low: float | None = None
    close: float | None = None
    volume: float | None = None


class IndicatorRecord(BaseModel):
    model_config = ConfigDict(extra="forbid")

    symbol: str | None = None
    trade_date: date | None = None
    name: str | None = None
    period: int | None = None
    value: float | None = None


class CorporateActionRecord(BaseModel):
    model_config = ConfigDict(extra="forbid")

    symbol: str
    ex_date: date | None = None
    action_type: str | None = None
    description: str | None = None
    ratio: str | None = None
    amount: float | None = None


class IndexRecord(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str
    symbol: str | None = None
    weight: float | None = None


class ScreenRecord(BaseModel):
    """One ranked row of a factor screen. Scores are 0-100 percentile ranks."""

    model_config = ConfigDict(extra="forbid")

    symbol: str
    company_name: str | None = None
    sector: str | None = None
    as_of: date | None = None
    close: float | None = None
    market_cap_cr: float | None = None
    pe_ttm: float | None = None
    pb: float | None = None
    roe_ttm: float | None = None
    revenue_yoy: float | None = None
    profit_yoy: float | None = None
    net_margin: float | None = None
    ret_6m: float | None = None
    ret_12m: float | None = None
    dist_52w_high: float | None = None
    volatility_1y: float | None = None
    max_drawdown_1y: float | None = None
    promoter_chg_qoq: float | None = None
    quality_score: float | None = None
    value_score: float | None = None
    momentum_score: float | None = None
    blend_score: float | None = None
    rank_score: float | None = None
    statement_basis: str | None = None
    quarters_contiguous: int | None = None


class ResearchEnvelope(BaseModel, Generic[T]):
    model_config = ConfigDict(extra="forbid")

    data: T
    meta: ResearchMeta
    lineage: list[ResearchLineage] = Field(default_factory=list)
    warnings: list[ResearchWarning] = Field(default_factory=list)


class ResearchPayload(BaseModel, Generic[T]):
    """Service result before the HTTP envelope adds request metadata."""

    model_config = ConfigDict(extra="forbid")

    data: T
    data_as_of: date | datetime | None = None
    truncated: bool = False
    next_cursor: str | None = None
    lineage: list[ResearchLineage] = Field(default_factory=list)
    warnings: list[ResearchWarning] = Field(default_factory=list)


class ResearchService(Protocol):
    """Read-only service required by the local research router."""

    def get_price_history(
        self, symbol: str, from_date: date | None, to_date: date | None, limit: int
    ) -> ResearchPayload[list[PriceRecord]]:
        ...

    def get_latest_price(self, symbol: str) -> ResearchPayload[PriceRecord | None]:
        ...

    def get_indicators(
        self,
        symbol: str,
        name: str,
        period: int,
        from_date: date | None,
        to_date: date | None,
        limit: int,
    ) -> ResearchPayload[list[IndicatorRecord]]:
        ...

    def get_corporate_actions(
        self, symbol: str, from_date: date | None, to_date: date | None, limit: int
    ) -> ResearchPayload[list[CorporateActionRecord]]:
        ...

    def list_indices(self, limit: int) -> ResearchPayload[list[IndexRecord]]:
        ...

    def screen_stocks(
        self, style: str, filters: dict[str, Any], limit: int
    ) -> ResearchPayload[list[ScreenRecord]]:
        ...

    def get_index_constituents(
        self, index_name: str, limit: int
    ) -> ResearchPayload[list[IndexRecord]]:
        ...
