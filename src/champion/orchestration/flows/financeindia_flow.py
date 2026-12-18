"""Load ``financeindia`` datasets into ClickHouse (silver) without re-inserting anything.

Raw files are landed by ``champion.providers.financeindia_provider`` (bronze, byte
for byte, idempotent). This flow parses the bronze output into typed tables:

* ``delivery_daily``       delivery quantity and % for every NSE security
* ``index_valuation_daily`` close, P/E, P/B and yield for every NSE index
* ``surveillance_daily``   GSM / ASM / ESM / pledge flags (NSE keeps only recent files)
* ``fii_dii_daily``        FII/DII cash-market net flows (live endpoint, accumulates)
* ``nse_security_profile`` sector / industry per symbol, from the equity quote

Every date table is keyed so a re-insert collapses, and each load first asks
ClickHouse which dates it already holds, so a second run fetches and inserts
nothing. The trading calendar comes from our own price table, so holidays never
cost a request.
"""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import polars as pl
from prefect import flow

from champion.orchestration.flows.research_data_flow import _client
from champion.providers.financeindia_parsers import (
    NotPublished,
    ProviderUnavailable,
    RateLimitedClient,
    parse_delivery,
    parse_fii_dii,
    parse_index_eod,
    parse_quote,
    parse_surveillance,
)
from champion.utils.logger import get_logger

logger = get_logger(__name__)

DDL = {
    "delivery_daily": """
        CREATE TABLE IF NOT EXISTS delivery_daily (
            trade_date Date, symbol String, series LowCardinality(String),
            close_price Nullable(Float64), ttl_trd_qty Nullable(Int64), turnover_lacs Nullable(Float64),
            no_of_trades Nullable(Int64), deliv_qty Nullable(Int64), deliv_pct Nullable(Float64),
            ingest_time DateTime64(3, 'UTC')
        ) ENGINE = ReplacingMergeTree(ingest_time) PARTITION BY toYear(trade_date)
        ORDER BY (trade_date, symbol, series)""",
    "index_valuation_daily": """
        CREATE TABLE IF NOT EXISTS index_valuation_daily (
            index_date Date, index_name String, open Nullable(Float64), high Nullable(Float64),
            low Nullable(Float64), close Nullable(Float64), points_change Nullable(Float64),
            change_pct Nullable(Float64), volume Nullable(Int64), turnover_cr Nullable(Float64),
            pe Nullable(Float64), pb Nullable(Float64), div_yield Nullable(Float64),
            ingest_time DateTime64(3, 'UTC')
        ) ENGINE = ReplacingMergeTree(ingest_time) ORDER BY (index_date, index_name)""",
    "surveillance_daily": """
        CREATE TABLE IF NOT EXISTS surveillance_daily (
            as_of Date, symbol String, series LowCardinality(String), status LowCardinality(String),
            gsm_stage Nullable(Int32), asm_long_stage Nullable(Int32), asm_short_stage Nullable(Int32),
            esm_stage Nullable(Int32), pledge_flag Nullable(Int32), total_pledge_flag Nullable(Int32),
            irp_flag Nullable(Int32), loss_making_flag Nullable(Int32),
            encumbered_over_50_flag Nullable(Int32), pe_over_50_flag Nullable(Int32),
            eps_zero_flag Nullable(Int32), failed_listing_fee_flag Nullable(Int32),
            other_flags String, ingest_time DateTime64(3, 'UTC')
        ) ENGINE = ReplacingMergeTree(ingest_time) ORDER BY (as_of, symbol)""",
    "fii_dii_daily": """
        CREATE TABLE IF NOT EXISTS fii_dii_daily (
            flow_date Date, category LowCardinality(String), buy_value Nullable(Float64),
            sell_value Nullable(Float64), net_value Nullable(Float64), ingest_time DateTime64(3, 'UTC')
        ) ENGINE = ReplacingMergeTree(ingest_time) ORDER BY (flow_date, category)""",
    "nse_security_profile": """
        CREATE TABLE IF NOT EXISTS nse_security_profile (
            symbol String, isin Nullable(String), macro LowCardinality(Nullable(String)),
            sector LowCardinality(Nullable(String)), industry LowCardinality(Nullable(String)),
            basic_industry LowCardinality(Nullable(String)), sector_pe Nullable(Float64),
            symbol_pe Nullable(Float64), sector_index Nullable(String),
            listing_status LowCardinality(Nullable(String)), trading_status LowCardinality(Nullable(String)),
            listing_date Nullable(Date), index_list Array(String), ingest_time DateTime64(3, 'UTC')
        ) ENGINE = ReplacingMergeTree(ingest_time) ORDER BY symbol""",
}

SPECS: dict[str, dict[str, Any]] = {
    "delivery_daily": {
        "dataset": "delivery_bhavcopy",
        "date_col": "trade_date",
        "parse": parse_delivery,
    },
    "index_valuation_daily": {
        "dataset": "index_close_all",
        "date_col": "index_date",
        "parse": parse_index_eod,
    },
}


def ensure_tables(client: Any) -> None:
    for ddl in DDL.values():
        client.command(ddl)


def trading_days(client: Any, since: date, until: date) -> list[date]:
    """Dates the market traded, taken from our own price table."""
    rows = client.query(
        "SELECT DISTINCT TradDt FROM normalized_equity_ohlc "
        "WHERE TradDt BETWEEN {a:Date} AND {b:Date} ORDER BY TradDt",
        parameters={"a": since, "b": until},
    ).result_rows
    return [r[0] for r in rows]


def stored_dates(client: Any, table: str, column: str, since: date) -> set[date]:
    rows = client.query(
        f"SELECT DISTINCT {column} FROM {table} WHERE {column} >= {{a:Date}}",
        parameters={"a": since},
    ).result_rows
    return {r[0] for r in rows}


def insert_rows(client: Any, table: str, rows: list[dict[str, Any]]) -> int:
    if not rows:
        return 0
    cols = list(rows[0].keys()) + ["ingest_time"]
    now = datetime.now(UTC)
    client.insert(table, [[*r.values(), now] for r in rows], column_names=cols)
    return len(rows)


def _read_bronze(path: Path) -> dict[str, list[Any]]:
    return pl.read_parquet(path, hive_partitioning=False).to_dict(as_series=False)


def load_dated_table(
    client: Any, bronze: Any, table: str, since: date, until: date
) -> dict[str, int]:
    """Fetch (into bronze) and load every trading day the table does not already hold."""
    spec = SPECS[table]
    have = stored_dates(client, table, spec["date_col"], since)
    todo = [d for d in trading_days(client, since, until) if d not in have]
    out = {"requested": len(todo), "loaded_days": 0, "rows": 0, "not_published": 0, "failed": 0}
    for d in todo:
        try:
            result = bronze.fetch(spec["dataset"], d, with_parsed=True)
            if result.status == "no_data":
                out["not_published"] += 1
                continue
            parsed = spec["parse"](_read_bronze(result.path.parent / "parsed.parquet"))
        except Exception as exc:  # one bad day must not stop the backfill
            logger.warning("financeindia_day_failed", table=table, day=str(d), error=str(exc)[:160])
            out["failed"] += 1
            continue
        out["rows"] += insert_rows(client, table, [r for r in parsed if r[spec["date_col"]] == d])
        out["loaded_days"] += 1
    return out


def load_surveillance(client: Any, bronze: Any, lookback_days: int = 14) -> dict[str, int]:
    """NSE keeps only recent surveillance files, so accumulate the days still available."""
    until = date.today()
    have = stored_dates(
        client, "surveillance_daily", "as_of", until - timedelta(days=lookback_days)
    )
    todo = [
        d
        for d in trading_days(client, until - timedelta(days=lookback_days), until)
        if d not in have
    ]
    out = {"requested": len(todo), "loaded_days": 0, "rows": 0, "not_published": 0}
    for d in todo:
        result = bronze.fetch("surveillance_indicators", d, with_parsed=True)
        if result.status == "no_data":
            out["not_published"] += 1
            continue
        rows = parse_surveillance(_read_bronze(result.path.parent / "parsed.parquet"), d)
        out["rows"] += insert_rows(client, "surveillance_daily", rows)
        out["loaded_days"] += 1
    return out


def load_fii_dii(client: Any, api: RateLimitedClient) -> dict[str, int]:
    rows = parse_fii_dii(api.fii_dii())
    have = {
        (r[0], r[1])
        for r in client.query("SELECT flow_date, category FROM fii_dii_daily").result_rows
    }
    new = [r for r in rows if (r["flow_date"], r["category"]) not in have]
    return {"fetched": len(rows), "inserted": insert_rows(client, "fii_dii_daily", new)}


def symbols_needing_profile(client: Any, limit: int) -> list[str]:
    """Liquid, in-universe symbols with no sector yet and no quote profile on file."""
    rows = client.query(
        """
        SELECT f.symbol FROM factor_snapshot AS f FINAL
        WHERE f.as_of = (SELECT max(as_of) FROM factor_snapshot) AND f.in_universe = 1
          AND f.symbol NOT IN (SELECT symbol FROM instrument_profile FINAL WHERE sector IS NOT NULL)
          AND f.symbol NOT IN (SELECT symbol FROM nse_security_profile FINAL)
        ORDER BY f.avg_value_20d DESC NULLS LAST LIMIT {n:UInt32}
        """,
        parameters={"n": limit},
    ).result_rows
    return [r[0] for r in rows]


def load_security_profiles(client: Any, api: RateLimitedClient, max_symbols: int) -> dict[str, int]:
    todo = symbols_needing_profile(client, max_symbols)
    out = {"requested": len(todo), "loaded": 0, "no_classification": 0, "failed": 0}
    for symbol in todo:
        try:
            row = parse_quote(symbol, api.quote(symbol))
        except ProviderUnavailable:
            logger.warning("financeindia_throttled_stop", at=symbol)
            break  # stop politely; the next run continues with the symbols still missing
        except (NotPublished, KeyError, ValueError, TypeError):
            out["failed"] += 1
            continue
        if row is None:
            out["no_classification"] += 1
            continue
        insert_rows(client, "nse_security_profile", [row])
        out["loaded"] += 1
    return out


@flow(name="financeindia-silver-etl")
def financeindia_silver_flow(
    since: date | None = None,
    until: date | None = None,
    max_profiles: int = 300,
    skip: tuple[str, ...] = (),
) -> dict[str, Any]:
    """Load financeindia data into ClickHouse; re-runs insert nothing that is already stored."""
    from champion.config import config
    from champion.providers.financeindia_provider import FinanceIndiaProvider as BronzeProvider

    until = until or date.today()
    since = since or until - timedelta(days=400)
    client = _client()
    ensure_tables(client)
    bronze = BronzeProvider(base_dir=Path(config.storage.data_dir) / "lake", pause_seconds=1.0)
    result: dict[str, Any] = {}
    for table in SPECS:
        if table not in skip:
            result[table] = load_dated_table(client, bronze, table, since, until)
    if "surveillance_daily" not in skip:
        result["surveillance_daily"] = load_surveillance(client, bronze)
    if "fii_dii_daily" not in skip or "nse_security_profile" not in skip:
        api = RateLimitedClient()
        if "fii_dii_daily" not in skip:
            result["fii_dii_daily"] = load_fii_dii(client, api)
        if "nse_security_profile" not in skip:
            result["nse_security_profile"] = load_security_profiles(client, api, max_profiles)
    logger.info("financeindia_silver_done", **{k: str(v) for k, v in result.items()})
    return result
