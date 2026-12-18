"""Bounded, read-only local research endpoints.

The router is deliberately a thin HTTP adapter. A repository/service is
injected through get_research_service; no ClickHouse or arbitrary SQL is
allowed at this boundary.
"""

from __future__ import annotations

import inspect
from datetime import date
from typing import Any
from uuid import uuid4

from fastapi import APIRouter, Depends, HTTPException, Query

from champion.api.config import APISettings, get_api_settings
from champion.api.dependencies import get_clickhouse_client
from champion.research.contracts import (
    CorporateActionRecord,
    IndexRecord,
    IndicatorRecord,
    PriceRecord,
    ResearchEnvelope,
    ResearchMeta,
    ResearchPayload,
    ResearchService,
    ScreenRecord,
)
from champion.research.repositories.clickhouse import ClickHouseResearchRepository
from champion.research.service import ClickHouseResearchService

router = APIRouter(prefix="/research", tags=["Research Gateway"])
MAX_LIMIT = 1_000
MAX_RANGE_DAYS = 3_660


def get_research_service(
    clickhouse=Depends(get_clickhouse_client),
    settings: APISettings = Depends(get_api_settings),
) -> ResearchService:
    """Return the application service when one is wired by the local app."""

    if clickhouse.client is None:
        raise HTTPException(status_code=503, detail="ClickHouse is not connected")
    repository = ClickHouseResearchRepository(
        clickhouse.client, database=settings.clickhouse_database
    )
    return ClickHouseResearchService(repository)


async def _resolve(value: Any) -> Any:
    return await value if inspect.isawaitable(value) else value


def _validate_symbol(value: str) -> str:
    symbol = value.strip().upper()
    allowed = "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-"
    if not symbol or len(symbol) > 32 or any(char not in allowed for char in symbol):
        raise HTTPException(status_code=422, detail="Invalid symbol")
    return symbol


def _validate_range(from_date: date | None, to_date: date | None) -> None:
    if from_date and to_date and from_date > to_date:
        raise HTTPException(status_code=422, detail="from must be on or before to")
    if from_date and to_date and (to_date - from_date).days > MAX_RANGE_DAYS:
        raise HTTPException(status_code=422, detail="Date range exceeds 10 years")


def _envelope(payload: ResearchPayload[Any], data: Any) -> ResearchEnvelope[Any]:
    count = len(data) if isinstance(data, list) else (0 if data is None else 1)
    return ResearchEnvelope(
        data=data,
        meta=ResearchMeta(
            request_id=uuid4(),
            data_as_of=payload.data_as_of,
            result_count=count,
            truncated=payload.truncated,
            next_cursor=payload.next_cursor,
        ),
        lineage=payload.lineage,
        warnings=payload.warnings,
    )


@router.get("/capabilities", response_model=ResearchEnvelope[dict[str, object]])
async def get_research_capabilities() -> ResearchEnvelope[dict[str, object]]:
    """Describe the local, read-only research surface."""

    return ResearchEnvelope(
        data={
            "status": "active_contract",
            "read_only": True,
            "arbitrary_sql": False,
            "authentication": "local_single_user",
            "human_approval_required_for_publication": True,
            "tools": [
                "get_price_history",
                "get_latest_price",
                "get_indicators",
                "get_corporate_actions",
                "list_indices",
                "get_index_constituents",
                "screen_stocks",
            ],
            "max_limit": MAX_LIMIT,
        },
        meta=ResearchMeta(request_id=uuid4(), result_count=1),
    )


@router.get("/price-history/{symbol}", response_model=ResearchEnvelope[list[PriceRecord]])
async def get_price_history(
    symbol: str,
    from_date: date | None = Query(None, alias="from"),
    to_date: date | None = Query(None, alias="to"),
    limit: int = Query(250, ge=1, le=MAX_LIMIT),
    service: ResearchService = Depends(get_research_service),
) -> ResearchEnvelope[list[PriceRecord]]:
    _validate_range(from_date, to_date)
    payload = await _resolve(
        service.get_price_history(_validate_symbol(symbol), from_date, to_date, limit)
    )
    return _envelope(payload, payload.data)


@router.get("/price-history/{symbol}/latest", response_model=ResearchEnvelope[PriceRecord])
async def get_latest_price(
    symbol: str,
    service: ResearchService = Depends(get_research_service),
) -> ResearchEnvelope[PriceRecord]:
    payload = await _resolve(service.get_latest_price(_validate_symbol(symbol)))
    if payload.data is None:
        raise HTTPException(status_code=404, detail="No price data found")
    return _envelope(payload, payload.data)


@router.get("/indicators/{symbol}", response_model=ResearchEnvelope[list[IndicatorRecord]])
async def get_indicators(
    symbol: str,
    name: str = Query("sma", min_length=1, max_length=32, pattern=r"^[A-Za-z0-9_-]+$"),
    period: int = Query(20, ge=1, le=500),
    from_date: date | None = Query(None, alias="from"),
    to_date: date | None = Query(None, alias="to"),
    limit: int = Query(250, ge=1, le=MAX_LIMIT),
    service: ResearchService = Depends(get_research_service),
) -> ResearchEnvelope[list[IndicatorRecord]]:
    _validate_range(from_date, to_date)
    try:
        payload = await _resolve(
            service.get_indicators(
                _validate_symbol(symbol), name.lower(), period, from_date, to_date, limit
            )
        )
    except ValueError as exc:  # unsupported indicator/period is a client error, not a 500
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    return _envelope(payload, payload.data)


@router.get(
    "/corporate-actions/{symbol}", response_model=ResearchEnvelope[list[CorporateActionRecord]]
)
async def get_corporate_actions(
    symbol: str,
    from_date: date | None = Query(None, alias="from"),
    to_date: date | None = Query(None, alias="to"),
    limit: int = Query(250, ge=1, le=MAX_LIMIT),
    service: ResearchService = Depends(get_research_service),
) -> ResearchEnvelope[list[CorporateActionRecord]]:
    _validate_range(from_date, to_date)
    payload = await _resolve(
        service.get_corporate_actions(_validate_symbol(symbol), from_date, to_date, limit)
    )
    return _envelope(payload, payload.data)


@router.get("/indices", response_model=ResearchEnvelope[list[IndexRecord]])
async def list_indices(
    limit: int = Query(250, ge=1, le=MAX_LIMIT),
    service: ResearchService = Depends(get_research_service),
) -> ResearchEnvelope[list[IndexRecord]]:
    payload = await _resolve(service.list_indices(limit))
    return _envelope(payload, payload.data)


@router.get("/screen", response_model=ResearchEnvelope[list[ScreenRecord]])
async def screen_stocks(
    style: str = Query("blend", pattern="^(blend|quality|value|momentum|fundamental)$"),
    sector: str | None = Query(None, max_length=128),
    min_market_cap_cr: float | None = Query(None, ge=0),
    max_market_cap_cr: float | None = Query(None, ge=0),
    min_pe: float | None = None,
    max_pe: float | None = None,
    min_roe: float | None = None,
    min_revenue_yoy: float | None = None,
    min_profit_yoy: float | None = None,
    min_quality: float | None = Query(None, ge=0, le=100),
    min_value: float | None = Query(None, ge=0, le=100),
    min_momentum: float | None = Query(None, ge=0, le=100),
    min_ret_6m: float | None = None,
    above_sma_200: bool = False,
    include_suspect_prices: bool = False,
    limit: int = Query(25, ge=1, le=MAX_LIMIT),
    service: ResearchService = Depends(get_research_service),
) -> ResearchEnvelope[list[ScreenRecord]]:
    """Rank the liquid equity universe on factor scores. Not investment advice."""

    filters = {
        k: v
        for k, v in {
            "sector": sector,
            "min_market_cap_cr": min_market_cap_cr,
            "max_market_cap_cr": max_market_cap_cr,
            "min_pe": min_pe,
            "max_pe": max_pe,
            "min_roe": min_roe,
            "min_revenue_yoy": min_revenue_yoy,
            "min_profit_yoy": min_profit_yoy,
            "min_quality": min_quality,
            "min_value": min_value,
            "min_momentum": min_momentum,
            "min_ret_6m": min_ret_6m,
            "above_sma_200": above_sma_200 or None,
            "include_suspect_prices": include_suspect_prices or None,
        }.items()
        if v is not None
    }
    try:
        payload = await _resolve(service.screen_stocks(style, filters, limit))
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    return _envelope(payload, payload.data)


@router.get(
    "/indices/{index_name}/constituents", response_model=ResearchEnvelope[list[IndexRecord]]
)
async def get_index_constituents(
    index_name: str,
    limit: int = Query(500, ge=1, le=MAX_LIMIT),
    service: ResearchService = Depends(get_research_service),
) -> ResearchEnvelope[list[IndexRecord]]:
    payload = await _resolve(service.get_index_constituents(_validate_symbol(index_name), limit))
    return _envelope(payload, payload.data)
