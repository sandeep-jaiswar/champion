"""Strict JSON Schema definitions exposed by the local adapter."""

from __future__ import annotations

from copy import deepcopy
from typing import Any

MAX_ROWS = 1_000
MAX_DATE_SPAN_DAYS = 3_660

_OBJECT = {"type": "object", "additionalProperties": False}
_SYMBOL = {"type": "string", "minLength": 1, "maxLength": 32, "pattern": r"^[A-Za-z0-9._&-]+$"}
_DATE = {"type": "string", "format": "date"}
_ROWS = {"type": "integer", "minimum": 1, "maximum": MAX_ROWS}


def _schema(properties: dict[str, Any], required: list[str]) -> dict[str, Any]:
    result = deepcopy(_OBJECT)
    result["properties"] = properties
    result["required"] = required
    return result


TOOL_DEFINITIONS: tuple[dict[str, Any], ...] = (
    {
        "name": "resolve_instrument",
        "description": "Resolve a local exchange symbol to Champion instrument identities.",
        "inputSchema": _schema(
            {"query": {"type": "string", "minLength": 1, "maxLength": 128}}, ["query"]
        ),
    },
    {
        "name": "get_price_history",
        "description": "Read bounded historical OHLC data from Champion.",
        "inputSchema": _schema(
            {"symbol": _SYMBOL, "start_date": _DATE, "end_date": _DATE, "limit": _ROWS},
            ["symbol", "start_date", "end_date"],
        ),
    },
    {
        "name": "get_financials",
        "description": "Read bounded, normalized financial statement periods.",
        "inputSchema": _schema({"symbol": _SYMBOL, "limit": _ROWS}, ["symbol"]),
    },
    {
        "name": "get_corporate_actions",
        "description": "Read corporate actions for a bounded date range.",
        "inputSchema": _schema(
            {"symbol": _SYMBOL, "start_date": _DATE, "end_date": _DATE, "limit": _ROWS},
            ["symbol", "start_date", "end_date"],
        ),
    },
    {
        "name": "get_index_constituents",
        "description": "Read constituents of a named index.",
        "inputSchema": _schema(
            {"index_name": {"type": "string", "minLength": 1, "maxLength": 128}, "limit": _ROWS},
            ["index_name"],
        ),
    },
    {
        "name": "screen_peers",
        "description": "Run a bounded peer screen using allowlisted filter fields.",
        "inputSchema": _schema(
            {
                "filters": {
                    "type": "object",
                    "additionalProperties": False,
                    "properties": {
                        "sector": {"type": "string", "maxLength": 128},
                        "industry": {"type": "string", "maxLength": 128},
                        "min_market_cap": {"type": "number", "minimum": 0},
                        "max_market_cap": {"type": "number", "minimum": 0},
                    },
                },
                "limit": _ROWS,
            },
            ["filters"],
        ),
    },
    {
        "name": "screen_stocks",
        "description": (
            "Rank the liquid Indian equity universe by factor scores (quality, value, momentum, "
            "blend) with allowlisted filters. Scores are percentile ranks, not recommendations."
        ),
        "inputSchema": _schema(
            {
                "style": {
                    "type": "string",
                    "enum": ["blend", "quality", "value", "momentum", "fundamental"],
                },
                "filters": {
                    "type": "object",
                    "additionalProperties": False,
                    "properties": {
                        "sector": {"type": "string", "maxLength": 128},
                        "min_market_cap_cr": {"type": "number", "minimum": 0},
                        "max_market_cap_cr": {"type": "number", "minimum": 0},
                        "min_pe": {"type": "number"},
                        "max_pe": {"type": "number"},
                        "min_roe": {"type": "number"},
                        "min_revenue_yoy": {"type": "number"},
                        "min_profit_yoy": {"type": "number"},
                        "min_quality": {"type": "number", "minimum": 0, "maximum": 100},
                        "min_value": {"type": "number", "minimum": 0, "maximum": 100},
                        "min_momentum": {"type": "number", "minimum": 0, "maximum": 100},
                        "min_ret_6m": {"type": "number"},
                        "above_sma_200": {"type": "boolean"},
                        "include_suspect_prices": {"type": "boolean"},
                    },
                },
                "limit": _ROWS,
            },
            ["filters"],
        ),
    },
    {
        "name": "get_macro_series",
        "description": "Read a bounded macroeconomic time series.",
        "inputSchema": _schema(
            {
                "series": {"type": "string", "minLength": 1, "maxLength": 128},
                "start_date": _DATE,
                "end_date": _DATE,
                "limit": _ROWS,
            },
            ["series", "start_date", "end_date"],
        ),
    },
    {
        "name": "get_data_lineage",
        "description": "Read lineage metadata for a named dataset or snapshot.",
        "inputSchema": _schema(
            {"dataset": {"type": "string", "minLength": 1, "maxLength": 128}}, ["dataset"]
        ),
    },
)

TOOL_DEFINITION_BY_NAME = {tool["name"]: tool for tool in TOOL_DEFINITIONS}
