"""Synchronous, read-only ClickHouse implementation of the research contract.

The implementation deliberately does not accept table names, column names, SQL
fragments, or sort expressions from callers. Identifiers and projections are
fixed in this module; values are passed through clickhouse-connect parameters.
"""

from __future__ import annotations

import re
from datetime import UTC, date, datetime
from typing import Any, Protocol
from uuid import uuid4

from champion.research.contracts import (
    ResearchEnvelope,
    ResearchLineage,
    ResearchMeta,
    ResearchWarning,
)
from champion.research.repositories.interfaces import ResearchRepository


class QueryResult(Protocol):
    result_rows: list[tuple[Any, ...]]


class QueryClient(Protocol):
    def query(self, query: str, parameters: dict[str, Any] | None = None) -> QueryResult:
        ...


_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_MAX_LIMIT = 5_000
_ALLOWED_STATEMENT_TYPES = frozenset({"STANDALONE", "CONSOLIDATED"})
_ALLOWED_INDICATORS = {
    "sma": {5: "sma_5", 10: "sma_10", 20: "sma_20", 50: "sma_50", 100: "sma_100", 200: "sma_200"},
    "ema": {12: "ema_12", 26: "ema_26", 50: "ema_50"},
    "rsi": {14: "rsi_14"},
}


class ClickHouseResearchRepository(ResearchRepository):
    """Read-only repository backed by an existing ClickHouse client."""

    _TABLES = {
        "prices": "normalized_equity_ohlc",
        "financials": "quarterly_financials",
        "corporate_actions": "corporate_actions",
        "indices": "index_constituent",
        "profile": "instrument_profile",
        "macro": "macro_indicators",
        "factors": "factor_snapshot",
    }

    def __init__(
        self,
        client: QueryClient,
        *,
        database: str = "champion",
        source: str = "clickhouse",
        dataset_version: str | None = None,
    ) -> None:
        if not _IDENTIFIER.fullmatch(database):
            raise ValueError("database must be a simple allowlisted ClickHouse identifier")
        self._client = client
        self._database = database
        self._source = source
        self._dataset_version = dataset_version

    def _table(self, dataset: str) -> str:
        try:
            return f"{self._database}.{self._TABLES[dataset]}"
        except KeyError as exc:  # defensive: callers cannot select arbitrary tables
            raise ValueError(f"unsupported research dataset: {dataset}") from exc

    @staticmethod
    def _limit(limit: int) -> int:
        if not 1 <= limit <= _MAX_LIMIT:
            raise ValueError(f"limit must be between 1 and {_MAX_LIMIT}")
        return limit

    @staticmethod
    def _date_range(from_date: date | None, to_date: date | None) -> None:
        if from_date and to_date and from_date > to_date:
            raise ValueError("from_date must not be after to_date")

    def _envelope(
        self,
        data: list[dict[str, Any]],
        *,
        dataset: str,
        data_as_of: date | datetime | None = None,
        warnings: list[ResearchWarning] | None = None,
    ) -> ResearchEnvelope[list[dict[str, Any]]]:
        now = datetime.now(UTC)
        return ResearchEnvelope(
            data=data,
            meta=ResearchMeta(
                request_id=uuid4(),
                data_as_of=data_as_of,
                result_count=len(data),
                truncated=False,
            ),
            lineage=[
                ResearchLineage(
                    source=self._source,
                    dataset=dataset,
                    dataset_version=self._dataset_version,
                    retrieved_at=now,
                    quality_status="unknown",
                )
            ],
            warnings=warnings or [],
        )

    def get_prices(
        self,
        symbol: str,
        *,
        from_date: date | None = None,
        to_date: date | None = None,
        limit: int = 500,
    ) -> ResearchEnvelope[list[dict[str, Any]]]:
        self._date_range(from_date, to_date)
        limit = self._limit(limit)
        conditions = ["TckrSymb = {symbol:String}"]
        parameters: dict[str, Any] = {"symbol": symbol.upper(), "limit": limit}
        if from_date:
            conditions.append("TradDt >= {from_date:Date}")
            parameters["from_date"] = from_date
        if to_date:
            conditions.append("TradDt <= {to_date:Date}")
            parameters["to_date"] = to_date
        query = f"""SELECT TckrSymb, FinInstrmId, TradDt, OpnPric, HghPric,
            LwPric, ClsPric, TtlTradgVol, TtlTrfVal, source, schema_version,
            event_id, ingest_time
            FROM {self._table('prices')}
            WHERE {' AND '.join(conditions)}
            ORDER BY TradDt DESC
            LIMIT {{limit:UInt32}}"""
        rows = self._client.query(query, parameters).result_rows
        data = [
            {
                "symbol": r[0],
                "instrument_id": r[1],
                "trade_date": r[2],
                "open": r[3],
                "high": r[4],
                "low": r[5],
                "close": r[6],
                "volume": r[7],
                "turnover": r[8],
                "source": r[9],
                "schema_version": r[10],
                "event_id": r[11],
                "ingest_time": r[12],
            }
            for r in rows
        ]
        return self._envelope(data, dataset="normalized_equity_ohlc")

    def get_financials(
        self,
        symbol: str,
        *,
        statement_type: str | None = None,
        from_date: date | None = None,
        to_date: date | None = None,
        limit: int = 100,
    ) -> ResearchEnvelope[list[dict[str, Any]]]:
        self._date_range(from_date, to_date)
        limit = self._limit(limit)
        parameters: dict[str, Any] = {"symbol": symbol.upper(), "limit": limit}
        conditions = ["symbol = {symbol:String}"]
        if statement_type:
            statement_type = statement_type.upper()
            if statement_type not in _ALLOWED_STATEMENT_TYPES:
                raise ValueError("statement_type must be STANDALONE or CONSOLIDATED")
            conditions.append("statement_type = {statement_type:String}")
            parameters["statement_type"] = statement_type
        if from_date:
            conditions.append("period_end_date >= {from_date:Date}")
            parameters["from_date"] = from_date
        if to_date:
            conditions.append("period_end_date <= {to_date:Date}")
            parameters["to_date"] = to_date
        query = f"""SELECT symbol, period_end_date, statement_type, period_type,
            filing_date, company_name, cin, audited_status,
            revenue_from_operations, profit_loss_for_period,
            basic_earnings_loss_per_share_from_continuing_operations,
            total_assets, equity, cash_and_cash_equivalents, source,
            schema_version, event_id, ingest_time
            FROM {self._table('financials')} FINAL
            WHERE {' AND '.join(conditions)}
            ORDER BY period_end_date DESC
            LIMIT {{limit:UInt32}}"""
        rows = self._client.query(query, parameters).result_rows
        fields = (
            "symbol",
            "period_end_date",
            "statement_type",
            "period_type",
            "filing_date",
            "company_name",
            "cin",
            "audited_status",
            "revenue",
            "profit_loss",
            "eps",
            "total_assets",
            "total_equity",
            "cash_and_cash_equivalents",
            "source",
            "schema_version",
            "event_id",
            "ingest_time",
        )
        data = [dict(zip(fields, row, strict=True)) for row in rows]
        return self._envelope(data, dataset="quarterly_financials")

    def get_corporate_actions(
        self,
        symbol: str | None = None,
        *,
        from_date: date | None = None,
        to_date: date | None = None,
        limit: int = 500,
    ) -> ResearchEnvelope[list[dict[str, Any]]]:
        self._date_range(from_date, to_date)
        limit = self._limit(limit)
        conditions: list[str] = []
        parameters: dict[str, Any] = {"limit": limit}
        if symbol:
            conditions.append("symbol = {symbol:String}")
            parameters["symbol"] = symbol.upper()
        if from_date:
            conditions.append("ex_date >= {from_date:Date}")
            parameters["from_date"] = from_date
        if to_date:
            conditions.append("ex_date <= {to_date:Date}")
            parameters["to_date"] = to_date
        query = f"""SELECT symbol, ex_date, ca_id, action_type, purpose,
            record_date, face_value, split_old_shares, split_new_shares,
            bonus_new_shares, bonus_existing, dividend_amount, dividend_type,
            rights_shares, rights_existing, rights_price, adjustment_factor,
            status, source, schema_version, event_id, ingest_time
            FROM {self._table('corporate_actions')}
            {'WHERE ' + ' AND '.join(conditions) if conditions else ''}
            ORDER BY ex_date DESC, symbol ASC
            LIMIT {{limit:UInt32}}"""
        rows = self._client.query(query, parameters).result_rows
        fields = (
            "symbol",
            "ex_date",
            "ca_id",
            "action_type",
            "purpose",
            "record_date",
            "face_value",
            "split_old_shares",
            "split_new_shares",
            "bonus_new_shares",
            "bonus_existing",
            "dividend_amount",
            "dividend_type",
            "rights_shares",
            "rights_existing",
            "rights_price",
            "adjustment_factor",
            "status",
            "source",
            "schema_version",
            "event_id",
            "ingest_time",
        )
        data = [dict(zip(fields, row, strict=True)) for row in rows]
        return self._envelope(data, dataset="corporate_actions")

    def get_indicators(
        self,
        symbol: str,
        *,
        indicator: str,
        period: int,
        from_date: date | None = None,
        to_date: date | None = None,
        limit: int = 500,
    ) -> ResearchEnvelope[list[dict[str, Any]]]:
        self._date_range(from_date, to_date)
        limit = self._limit(limit)
        column = _ALLOWED_INDICATORS.get(indicator.lower(), {}).get(period)
        if column is None:
            raise ValueError("indicator and period are not supported by the feature projection")
        parameters: dict[str, Any] = {"symbol": symbol.upper(), "limit": limit}
        conditions = ["symbol = {symbol:String}"]
        if from_date:
            conditions.append("trade_date >= {from_date:Date}")
            parameters["from_date"] = from_date
        if to_date:
            conditions.append("trade_date <= {to_date:Date}")
            parameters["to_date"] = to_date
        query = f"""SELECT symbol, trade_date, {column}, feature_timestamp
            FROM {self._table('features') if 'features' in self._TABLES else f'{self._database}.features_equity_indicators'}
            WHERE {' AND '.join(conditions)}
            ORDER BY trade_date DESC, feature_timestamp DESC
            LIMIT 1 BY trade_date
            LIMIT {{limit:UInt32}}"""
        rows = self._client.query(query, parameters).result_rows
        data = [
            {
                "symbol": row[0],
                "trade_date": row[1],
                "name": indicator.lower(),
                "period": period,
                "value": row[2],
                "feature_timestamp": row[3],
            }
            for row in rows
        ]
        return self._envelope(data, dataset="features_equity_indicators")

    def get_indices(
        self,
        index_name: str | None = None,
        *,
        as_of_date: date | None = None,
        limit: int = 500,
    ) -> ResearchEnvelope[list[dict[str, Any]]]:
        limit = self._limit(limit)
        parameters: dict[str, Any] = {"limit": limit}
        conditions: list[str] = []
        if index_name:
            conditions.append("index_name = {index_name:String}")
            parameters["index_name"] = index_name.upper()
        if as_of_date:
            conditions.append("effective_date <= {as_of_date:Date}")
            parameters["as_of_date"] = as_of_date
        if index_name:
            # Membership snapshots are stored whole; return only the one in force.
            cap = " AND effective_date <= {as_of_date:Date}" if as_of_date else ""
            conditions.append(
                "effective_date = (SELECT max(effective_date) FROM "
                f"{self._table('indices')} WHERE index_name = {{index_name:String}}{cap})"
            )
        query = f"""SELECT index_name, symbol, effective_date, company_name,
            weight, free_float_market_cap, shares_for_index, action, sector,
            industry, isin, source, schema_version, event_id, ingest_time
            FROM {self._table('indices')}
            {'WHERE ' + ' AND '.join(conditions) if conditions else ''}
            ORDER BY effective_date DESC, weight DESC, symbol ASC
            LIMIT {{limit:UInt32}}"""
        rows = self._client.query(query, parameters).result_rows
        fields = (
            "index_name",
            "symbol",
            "effective_date",
            "company_name",
            "weight",
            "free_float_market_cap",
            "shares_for_index",
            "action",
            "sector",
            "industry",
            "isin",
            "source",
            "schema_version",
            "event_id",
            "ingest_time",
        )
        data = [dict(zip(fields, row, strict=True)) for row in rows]
        return self._envelope(data, dataset="index_constituent", data_as_of=as_of_date)

    @staticmethod
    def _like(text: str) -> str:
        return "%" + text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"

    def resolve_instrument(
        self, query: str, *, limit: int = 10
    ) -> ResearchEnvelope[list[dict[str, Any]]]:
        limit = self._limit(limit)
        text = query.strip()
        if not text:
            raise ValueError("query must not be empty")
        sql = f"""SELECT symbol, company_name, isin, sector, has_financials,
                multiIf(symbol = {{exact:String}}, 0, isin = {{exact:String}}, 1,
                        positionCaseInsensitive(company_name, {{raw:String}}) = 1, 2, 3) AS rank
            FROM {self._table('profile')} FINAL
            WHERE symbol = {{exact:String}} OR isin = {{exact:String}}
               OR company_name ILIKE {{pattern:String}}
            ORDER BY rank, length(symbol), symbol
            LIMIT {{limit:UInt32}}"""
        params = {"exact": text.upper(), "raw": text, "pattern": self._like(text), "limit": limit}
        rows = self._client.query(sql, params).result_rows
        data = [
            {
                "symbol": r[0],
                "company_name": r[1],
                "isin": r[2],
                "sector": r[3],
                "has_financials": bool(r[4]),
            }
            for r in rows
        ]
        return self._envelope(data, dataset="instrument_profile")

    def screen_peers(
        self, filters: dict[str, Any], *, limit: int = 50
    ) -> ResearchEnvelope[list[dict[str, Any]]]:
        """Screen listed companies. Market cap is derived: latest close x (paid-up / face value).

        Units: INR crore. Paid-up capital is stored in crore, face value in INR.
        """
        limit = self._limit(limit)
        allowed = {"sector", "industry", "min_market_cap", "max_market_cap"}
        unknown = set(filters) - allowed
        if unknown:
            raise ValueError(f"unsupported filters: {sorted(unknown)}")
        as_of = self._client.query(f"SELECT max(TradDt) FROM {self._table('prices')}").result_rows[
            0
        ][0]
        if as_of is None:
            return self._envelope([], dataset="normalized_equity_ohlc")
        cap = "(px.close * sh.paid_up / sh.face)"
        conditions: list[str] = []
        params: dict[str, Any] = {"limit": limit, "as_of": as_of}
        if "sector" in filters or "industry" in filters:
            # Only NSE's coarse Industry is known, stored as sector; both filters match it.
            conditions.append("lower(p.sector) = lower({sector:String})")
            params["sector"] = filters.get("sector") or filters.get("industry")
        if "min_market_cap" in filters:
            conditions.append(f"{cap} >= {{min_cap:Float64}}")
            params["min_cap"] = float(filters["min_market_cap"])
        if "max_market_cap" in filters:
            conditions.append(f"{cap} <= {{max_cap:Float64}}")
            params["max_cap"] = float(filters["max_market_cap"])
        where = f"WHERE {' AND '.join(conditions)}" if conditions else ""
        sql = f"""SELECT p.symbol, p.company_name, p.sector, px.close, {cap} AS market_cap_cr
            FROM {self._table('profile')} AS p FINAL
            INNER JOIN (
                SELECT TckrSymb AS symbol, argMax(ClsPric, TradDt) AS close
                FROM {self._table('prices')}
                WHERE TradDt > {{as_of:Date}} - 14 AND TradDt <= {{as_of:Date}} AND ClsPric > 0
                GROUP BY TckrSymb
            ) AS px ON px.symbol = p.symbol
            INNER JOIN (
                SELECT symbol,
                    argMax(paid_up_value_of_equity_share_capital, period_end_date) AS paid_up,
                    argMax(face_value_of_equity_share_capital, period_end_date) AS face
                FROM {self._table('financials')}
                WHERE paid_up_value_of_equity_share_capital > 0
                  AND face_value_of_equity_share_capital > 0
                GROUP BY symbol
            ) AS sh ON sh.symbol = p.symbol
            {where}
            ORDER BY market_cap_cr DESC
            LIMIT {{limit:UInt32}}"""
        rows = self._client.query(sql, params).result_rows
        data = [
            {
                "symbol": r[0],
                "company_name": r[1],
                "sector": r[2],
                "close": r[3],
                "market_cap_cr": round(r[4], 2),
            }
            for r in rows
        ]
        env = self._envelope(
            data,
            dataset="instrument_profile+normalized_equity_ohlc+quarterly_financials",
            data_as_of=as_of,
            warnings=[
                ResearchWarning(
                    code="derived_market_cap",
                    message="Market cap = latest close x paid-up capital / face value (INR crore); "
                    "sector is NSE index Industry and is known only for index members.",
                    severity="info",
                )
            ],
        )
        return env

    # Rank expressions are fixed strings (never user input); styles map to one of them.
    _SCREEN_STYLES = {
        "blend": "s.blend_score",
        "quality": "s.quality_score",
        "value": "s.value_score",
        "momentum": "s.momentum_score",
        "fundamental": "(0.6 * s.quality_score + 0.4 * s.value_score)",
    }
    _SCREEN_FILTERS = {
        "sector",
        "min_market_cap_cr",
        "max_market_cap_cr",
        "min_pe",
        "max_pe",
        "min_roe",
        "min_revenue_yoy",
        "min_profit_yoy",
        "min_quality",
        "min_value",
        "min_momentum",
        "min_ret_6m",
        "above_sma_200",
        "include_suspect_prices",
    }

    def screen_stocks(
        self,
        style: str = "blend",
        filters: dict[str, Any] | None = None,
        *,
        limit: int = 25,
        as_of_date: date | None = None,
    ) -> ResearchEnvelope[list[dict[str, Any]]]:
        """Rank the liquid equity universe on stored factor scores (read-only, allowlisted).

        Defaults exclude names whose adjusted price series still has a >50% one-day
        move (likely an unadjusted demerger), because their returns are unreliable.
        """
        filters = dict(filters or {})
        limit = self._limit(limit)
        if style not in self._SCREEN_STYLES:
            raise ValueError(f"style must be one of {sorted(self._SCREEN_STYLES)}")
        unknown = set(filters) - self._SCREEN_FILTERS
        if unknown:
            raise ValueError(f"unsupported filters: {sorted(unknown)}")
        rank = self._SCREEN_STYLES[style]
        params: dict[str, Any] = {"limit": limit}
        if as_of_date:
            as_of_sql = "{as_of:Date}"
            params["as_of"] = as_of_date
        else:
            as_of_sql = f"(SELECT max(as_of) FROM {self._table('factors')})"
        conditions = [f"s.as_of = {as_of_sql}", "s.in_universe = 1", f"{rank} IS NOT NULL"]
        numeric = {
            "min_market_cap_cr": ("s.market_cap_cr >=", "Float64"),
            "max_market_cap_cr": ("s.market_cap_cr <=", "Float64"),
            "min_pe": ("s.pe_ttm >=", "Float64"),
            "max_pe": ("s.pe_ttm <=", "Float64"),
            "min_roe": ("s.roe_ttm >=", "Float64"),
            "min_revenue_yoy": ("s.revenue_yoy >=", "Float64"),
            "min_profit_yoy": ("s.profit_yoy >=", "Float64"),
            "min_quality": ("s.quality_score >=", "Float64"),
            "min_value": ("s.value_score >=", "Float64"),
            "min_momentum": ("s.momentum_score >=", "Float64"),
            "min_ret_6m": ("s.ret_6m >=", "Float64"),
        }
        for name, (clause, typ) in numeric.items():
            if name in filters:
                conditions.append(f"{clause} {{{name}:{typ}}}")
                params[name] = float(filters[name])
        if "sector" in filters:
            conditions.append("lower(p.sector) = lower({sector:String})")
            params["sector"] = str(filters["sector"])
        if filters.get("above_sma_200"):
            conditions.append("s.above_sma_200 = 1")
        if not filters.get("include_suspect_prices"):
            conditions.append("(s.max_1d_move IS NULL OR s.max_1d_move <= 0.5)")
        sql = f"""SELECT s.symbol, p.company_name, p.sector, s.as_of, s.close_adj, s.market_cap_cr,
                s.pe_ttm, s.pb, s.roe_ttm, s.revenue_yoy, s.profit_yoy, s.net_margin,
                s.ret_6m, s.ret_12m, s.dist_52w_high, s.volatility_1y, s.max_drawdown_1y,
                s.promoter_chg_qoq, s.quality_score, s.value_score, s.momentum_score,
                s.blend_score, {rank} AS rank_score, s.statement_basis, s.quarters_contiguous
            FROM {self._table('factors')} AS s FINAL
            LEFT JOIN {self._table('profile')} AS p FINAL ON p.symbol = s.symbol
            WHERE {' AND '.join(conditions)}
            ORDER BY rank_score DESC, s.symbol
            LIMIT {{limit:UInt32}}"""
        rows = self._client.query(sql, params).result_rows
        keys = [
            "symbol",
            "company_name",
            "sector",
            "as_of",
            "close",
            "market_cap_cr",
            "pe_ttm",
            "pb",
            "roe_ttm",
            "revenue_yoy",
            "profit_yoy",
            "net_margin",
            "ret_6m",
            "ret_12m",
            "dist_52w_high",
            "volatility_1y",
            "max_drawdown_1y",
            "promoter_chg_qoq",
            "quality_score",
            "value_score",
            "momentum_score",
            "blend_score",
            "rank_score",
            "statement_basis",
            "quarters_contiguous",
        ]
        data = [dict(zip(keys, row, strict=True)) for row in rows]
        as_of = data[0]["as_of"] if data else None
        return self._envelope(
            data,
            dataset="factor_snapshot",
            data_as_of=as_of,
            warnings=[
                ResearchWarning(
                    code="screen_is_not_advice",
                    message="Scores are percentile ranks within the liquid INE-equity universe, "
                    "not recommendations. Ownership uses promoter holding only (no FII/DII/MF/pledge "
                    "in the source). Prices are split/bonus adjusted; demergers are not.",
                    severity="info",
                )
            ],
        )

    _FACTOR_FIELDS = (
        "as_of",
        "in_universe",
        "close_adj",
        "market_cap_cr",
        "pe_ttm",
        "pb",
        "earnings_yield",
        "roe_ttm",
        "net_margin",
        "operating_margin",
        "revenue_yoy",
        "profit_yoy",
        "eps_yoy",
        "ttm_eps",
        "debt_to_equity",
        "ret_1m",
        "ret_3m",
        "ret_6m",
        "ret_12m",
        "mom_12_1",
        "dist_52w_high",
        "volatility_1y",
        "max_drawdown_1y",
        "max_1d_move",
        "avg_value_20d",
        "above_sma_200",
        "promoter_pct",
        "promoter_chg_qoq",
        "net_deal_value_90d",
        "deals_90d",
        "quality_score",
        "value_score",
        "momentum_score",
        "ownership_score",
        "blend_score",
        "statement_basis",
        "quarters_contiguous",
        "latest_period",
    )

    def get_factors(self, symbol: str) -> ResearchEnvelope[dict[str, Any]]:
        """Latest stored factor row for one symbol (empty dict when it has none)."""
        cols = ", ".join(self._FACTOR_FIELDS)
        rows = self._client.query(
            f"SELECT {cols} FROM {self._table('factors')} FINAL "
            "WHERE symbol = {symbol:String} ORDER BY as_of DESC LIMIT 1",
            {"symbol": symbol.upper()},
        ).result_rows
        data = dict(zip(self._FACTOR_FIELDS, rows[0], strict=True)) if rows else {}
        return self._envelope_dict(data, dataset="factor_snapshot", data_as_of=data.get("as_of"))

    def get_macro_series(
        self,
        series: str,
        *,
        from_date: date | None = None,
        to_date: date | None = None,
        limit: int = 500,
    ) -> ResearchEnvelope[list[dict[str, Any]]]:
        self._date_range(from_date, to_date)
        limit = self._limit(limit)
        conditions = ["indicator_code = {code:String}"]
        params: dict[str, Any] = {"code": series.strip().upper(), "limit": limit}
        if from_date:
            conditions.append("indicator_date >= {from_date:Date}")
            params["from_date"] = from_date
        if to_date:
            conditions.append("indicator_date <= {to_date:Date}")
            params["to_date"] = to_date
        sql = f"""SELECT indicator_code, indicator_date, argMax(value, ingest_time),
                any(unit), any(indicator_name), any(frequency), any(source)
            FROM {self._table('macro')}
            WHERE {' AND '.join(conditions)}
            GROUP BY indicator_code, indicator_date
            ORDER BY indicator_date DESC
            LIMIT {{limit:UInt32}}"""
        rows = self._client.query(sql, params).result_rows
        fields = ("series", "date", "value", "unit", "name", "frequency", "source")
        data = [dict(zip(fields, r, strict=True)) for r in rows]
        return self._envelope(
            data, dataset="macro_indicators", data_as_of=data[0]["date"] if data else None
        )

    # dataset -> (data-date column or None, ingest-time column)
    _LINEAGE = {
        "normalized_equity_ohlc": ("TradDt", "ingest_time"),
        "features_equity_indicators": ("trade_date", "feature_timestamp"),
        "quarterly_financials": ("period_end_date", "ingest_time"),
        "corporate_actions": ("ex_date", "ingest_time"),
        "index_constituent": ("effective_date", "ingest_time"),
        "macro_indicators": ("indicator_date", "ingest_time"),
        "instrument_profile": (None, "ingest_time"),
        "factor_snapshot": ("as_of", "ingest_time"),
    }

    def get_lineage(self, dataset: str) -> ResearchEnvelope[dict[str, Any]]:
        """Freshness/volume facts for one allowlisted dataset."""
        if dataset not in self._LINEAGE:
            raise ValueError(f"unknown dataset; choose one of {sorted(self._LINEAGE)}")
        column, ingest = self._LINEAGE[dataset]
        select = f"count(), max({ingest})" + (f", min({column}), max({column})" if column else "")
        row = self._client.query(f"SELECT {select} FROM {self._database}.{dataset}").result_rows[0]
        data: dict[str, Any] = {"dataset": dataset, "row_count": row[0], "last_ingest_time": row[1]}
        if column:
            data.update({"earliest_data_date": row[2], "latest_data_date": row[3]})
        return self._envelope_dict(data, dataset=dataset, data_as_of=data.get("latest_data_date"))

    def _envelope_dict(
        self, data: dict[str, Any], *, dataset: str, data_as_of: date | datetime | None = None
    ) -> ResearchEnvelope[dict[str, Any]]:
        env = self._envelope([], dataset=dataset, data_as_of=data_as_of)
        return ResearchEnvelope(
            data=data,
            meta=env.meta.model_copy(update={"result_count": 1}),
            lineage=env.lineage,
            warnings=env.warnings,
        )

    def get_metadata(self) -> ResearchEnvelope[dict[str, Any]]:
        return ResearchEnvelope(
            data={
                "read_only": True,
                "arbitrary_sql": False,
                "datasets": {
                    name: {"table": table, "database": self._database}
                    for name, table in self._TABLES.items()
                },
                "parameterized_values": True,
                "max_limit": _MAX_LIMIT,
            },
            meta=ResearchMeta(request_id=uuid4(), result_count=len(self._TABLES)),
            lineage=[
                ResearchLineage(
                    source=self._source,
                    dataset="research_repository_metadata",
                    dataset_version=self._dataset_version,
                    retrieved_at=datetime.now(UTC),
                    quality_status="known",
                )
            ],
        )
