"""Flows that populate datasets the research API/MCP depend on.

* ``index_constituents_archive_flow`` - NSE index membership from the static
  archive CSVs (no cookie/anti-bot handling needed) -> ``index_constituent``.
* ``features_indicators_flow`` - SMA/EMA/RSI computed from
  ``normalized_equity_ohlc`` -> ``features_equity_indicators``.

Both are idempotent: the target tables are ReplacingMergeTree, so re-runs
replace rather than duplicate.
"""

from __future__ import annotations

import io
from datetime import UTC, date, datetime, timedelta
from typing import Any
from uuid import uuid4

import httpx
import polars as pl
from prefect import flow, task

from champion.research.adjustments import apply_adjustments, build_events
from champion.research.factors import (
    assemble_snapshot,
    deal_flow,
    fundamental_factors,
    ownership_factors,
    price_factors,
)
from champion.utils.logger import get_logger

logger = get_logger(__name__)

ARCHIVE_BASE = "https://nsearchives.nseindia.com/content/indices"
INDEX_ARCHIVE_FILES: dict[str, str] = {
    "NIFTY50": "ind_nifty50list.csv",
    "NIFTYNEXT50": "ind_niftynext50list.csv",
    "NIFTY100": "ind_nifty100list.csv",
    "NIFTY200": "ind_nifty200list.csv",
    "NIFTY500": "ind_nifty500list.csv",
    "NIFTYBANK": "ind_niftybanklist.csv",
    "NIFTYIT": "ind_niftyitlist.csv",
    "NIFTYMIDCAP50": "ind_niftymidcap50list.csv",
    "NIFTYMIDCAP100": "ind_niftymidcap100list.csv",
    "NIFTYSMALLCAP100": "ind_niftysmallcap100list.csv",
    "NIFTYTOTALMARKET": "ind_niftytotalmarket_list.csv",
    "NIFTYLARGEMIDCAP250": "ind_niftylargemidcap250list.csv",
    "NIFTYMIDCAP150": "ind_niftymidcap150list.csv",
    "NIFTYSMALLCAP250": "ind_niftysmallcap250list.csv",
    "NIFTYSMALLCAP50": "ind_niftysmallcap50list.csv",
    "NIFTYMICROCAP250": "ind_niftymicrocap250_list.csv",
}
# The research API upper-cases index names; keep the same canonical keys.
SMA_WINDOWS = (5, 10, 20, 50, 100, 200)
EMA_SPANS = (12, 26, 50)
RSI_WINDOW = 14
WARMUP_DAYS = 330  # >200 trading days of history before the first stored row


def _client() -> Any:
    import clickhouse_connect

    from champion.api.config import get_api_settings

    s = get_api_settings()
    return clickhouse_connect.get_client(
        host=s.clickhouse_host,
        port=s.clickhouse_port,
        username=s.clickhouse_user,
        password=s.clickhouse_password,
        database=s.clickhouse_database,
    )


@task(retries=3, retry_delay_seconds=10)
def fetch_index_csv(index_name: str) -> pl.DataFrame:
    url = f"{ARCHIVE_BASE}/{INDEX_ARCHIVE_FILES[index_name]}"
    resp = httpx.get(url, headers={"User-Agent": "Mozilla/5.0"}, timeout=30, follow_redirects=True)
    resp.raise_for_status()
    return pl.read_csv(io.BytesIO(resp.content))


@flow(name="index-constituents-archive-etl")
def index_constituents_archive_flow(
    indices: list[str] | None = None, effective_date: date | None = None
) -> dict[str, int]:
    """Load current membership of NSE indices into ClickHouse.

    The archive lists membership only (no weights), so ``weight`` stays NULL.
    """
    indices = indices or list(INDEX_ARCHIVE_FILES)
    effective_date = effective_date or date.today()
    now = datetime.now(UTC).replace(tzinfo=None)
    client = _client()
    cols = [
        "index_name",
        "symbol",
        "effective_date",
        "event_id",
        "event_time",
        "ingest_time",
        "source",
        "schema_version",
        "isin",
        "company_name",
        "action",
        "industry",
        "metadata",
    ]
    loaded: dict[str, int] = {}
    for name in indices:
        try:
            df = fetch_index_csv(name)
        except Exception as exc:  # one missing/renamed file must not stop the rest
            logger.warning("index_archive_fetch_failed", index=name, error=str(exc))
            continue
        latest = client.query(
            "SELECT symbol FROM index_constituent WHERE index_name = {n:String} AND effective_date = "
            "(SELECT max(effective_date) FROM index_constituent WHERE index_name = {n:String})",
            {"n": name},
        ).result_rows
        if {r[0] for r in latest} == {x.strip() for x in df["Symbol"].to_list()}:
            logger.info("index_membership_unchanged", index=name, members=len(latest))
            loaded[name] = 0
            continue
        rows = [
            [
                name,
                r["Symbol"].strip(),
                effective_date,
                str(uuid4()),
                now,
                now,
                "nse_archive",
                "index-archive-v1",
                r.get("ISIN Code"),
                r.get("Company Name"),
                "ADD",
                r.get("Industry"),
                {"series": str(r.get("Series") or "")},
            ]
            for r in df.to_dicts()
        ]
        client.insert("index_constituent", rows, column_names=cols)
        loaded[name] = len(rows)
        logger.info("index_constituents_loaded", index=name, rows=len(rows))
    if not loaded:
        raise RuntimeError("No index constituent files could be fetched")
    return loaded


FEATURE_VERSION = "v3"  # v3 = indicators computed on split/bonus-adjusted closes


def load_adjustment_events(client: Any) -> pl.DataFrame:
    """Split/bonus events from ``corporate_actions`` as candidate price-division factors."""
    cols = [
        "symbol",
        "ex_date",
        "action_type",
        "adjustment_factor",
        "split_old_shares",
        "split_new_shares",
        "bonus_new_shares",
        "bonus_existing",
        "purpose",
    ]
    rows = client.query(
        f"SELECT {', '.join(cols)} FROM corporate_actions "
        "WHERE action_type IN ('SPLIT', 'BONUS') AND ex_date >= '2015-01-01'"
    ).result_rows
    return build_events(pl.DataFrame(rows, schema=cols, orient="row", infer_schema_length=None))


def compute_indicator_frame(df: pl.DataFrame) -> pl.DataFrame:
    """Per-symbol SMA/EMA/RSI from columns symbol, trade_date, close."""
    df = df.sort(["symbol", "trade_date"])
    exprs: list[pl.Expr] = []
    for w in SMA_WINDOWS:
        exprs.append(
            pl.col("close")
            .rolling_mean(window_size=w, min_periods=w)
            .over("symbol")
            .alias(f"sma_{w}")
        )
    for s in EMA_SPANS:
        exprs.append(
            pl.col("close")
            .ewm_mean(span=s, adjust=False, min_periods=s)
            .over("symbol")
            .alias(f"ema_{s}")
        )
    df = df.with_columns(exprs)
    df = df.with_columns(pl.col("close").diff().over("symbol").alias("_d"))
    df = df.with_columns(
        [
            pl.col("_d").clip(lower_bound=0).alias("_up"),
            (-pl.col("_d")).clip(lower_bound=0).alias("_dn"),
        ]
    )
    df = df.with_columns(
        [
            pl.col("_up")
            .ewm_mean(alpha=1 / RSI_WINDOW, adjust=False, min_periods=RSI_WINDOW)
            .over("symbol")
            .alias("_gain"),
            pl.col("_dn")
            .ewm_mean(alpha=1 / RSI_WINDOW, adjust=False, min_periods=RSI_WINDOW)
            .over("symbol")
            .alias("_loss"),
        ]
    )
    return df.with_columns(
        pl.when(pl.col("_loss") == 0)
        .then(100.0)
        .otherwise(100.0 - 100.0 / (1.0 + pl.col("_gain") / pl.col("_loss")))
        .alias("rsi_14")
    ).drop(["_d", "_up", "_dn", "_gain", "_loss"])


@flow(name="features-indicators-etl")
def features_indicators_flow(
    keep_days: int = 360, batch_size: int = 200_000, full_refresh: bool = False
) -> dict[str, Any]:
    """Compute indicators from normalized OHLC and load the last ``keep_days``.

    The table has a 1-year TTL, so only that window is stored; earlier history
    is read purely as warm-up for the 200-day SMA.
    """
    client = _client()
    max_date = client.query("SELECT max(TradDt) FROM normalized_equity_ohlc").result_rows[0][0]
    if max_date is None:
        raise RuntimeError("normalized_equity_ohlc is empty; run the OHLC ETL first")
    cutoff = max_date - timedelta(days=keep_days)
    start = cutoff - timedelta(days=WARMUP_DAYS)
    rows = client.query(
        "SELECT TckrSymb, TradDt, argMax(ClsPric, ingest_time) AS close "
        "FROM normalized_equity_ohlc WHERE TradDt >= {s:Date} AND ClsPric IS NOT NULL "
        "GROUP BY TckrSymb, TradDt",
        {"s": start},
    ).result_rows
    df = pl.DataFrame(rows, schema=["symbol", "trade_date", "close"], orient="row")
    # Raw exchange prices jump on splits/bonuses; indicators must run on adjusted closes.
    df, adj_report = apply_adjustments(df, load_adjustment_events(client))
    df = df.with_columns(pl.col("adj_close").alias("close")).drop("adj_close")
    out = compute_indicator_frame(df).filter(pl.col("trade_date") >= cutoff)
    skipped = 0
    if not full_refresh:
        # Past indicators depend only on history, so normally only newer days are inserted.
        # A symbol is recomputed in full when its stored rows predate price adjustment
        # (version) or a split/bonus has gone ex since they were computed.
        last = pl.DataFrame(
            client.query(
                "SELECT symbol, max(trade_date) AS last_date, "
                "toDate(max(feature_timestamp)) AS last_calc, "
                "argMax(feature_version, feature_timestamp) AS version "
                "FROM features_equity_indicators GROUP BY symbol"
            ).result_rows,
            schema={
                "symbol": pl.Utf8,
                "last_date": pl.Date,
                "last_calc": pl.Date,
                "version": pl.Utf8,
            },
            orient="row",
        )
        stale = {sym for sym, ex_date, _ in adj_report.applied if ex_date >= cutoff}
        refresh = set(last.filter(pl.col("version") != FEATURE_VERSION)["symbol"].to_list())
        refresh |= {
            sym
            for sym, ex_date, _ in adj_report.applied
            if sym in stale
            and ex_date
            >= (last.filter(pl.col("symbol") == sym)["last_calc"].to_list() or [ex_date])[0]
        }
        before = len(out)
        out = (
            out.join(last.select("symbol", "last_date"), on="symbol", how="left")
            .filter(
                pl.col("last_date").is_null()
                | (pl.col("trade_date") > pl.col("last_date"))
                | pl.col("symbol").is_in(sorted(refresh))
            )
            .drop("last_date")
        )
        skipped = before - len(out)
    now = datetime.now(UTC).replace(tzinfo=None)
    cols = [
        "symbol",
        "trade_date",
        "feature_timestamp",
        "feature_version",
        *[f"sma_{w}" for w in SMA_WINDOWS],
        *[f"ema_{s}" for s in EMA_SPANS],
        "rsi_14",
    ]
    out = out.with_columns(
        [pl.lit(now).alias("feature_timestamp"), pl.lit(FEATURE_VERSION).alias("feature_version")]
    ).select(cols)
    total = 0
    for i in range(0, len(out), batch_size):
        chunk = out.slice(i, batch_size)
        client.insert("features_equity_indicators", chunk.rows(), column_names=cols)
        total += len(chunk)
    logger.info("features_loaded", rows=total, skipped_existing=skipped, through=str(max_date))
    return {"rows": total, "skipped_existing": skipped, "data_through": str(max_date)}


PROFILE_DDL = """
CREATE TABLE IF NOT EXISTS instrument_profile (
    symbol       String,
    company_name Nullable(String),
    isin         Nullable(String),
    sector       LowCardinality(Nullable(String)),
    sector_source LowCardinality(Nullable(String)),
    ingest_time  DateTime64(3, 'UTC')
) ENGINE = ReplacingMergeTree(ingest_time) ORDER BY symbol
"""


@flow(name="instrument-profile-etl")
def instrument_profile_flow() -> dict[str, int]:
    """Build one clean row per symbol: identity from ``symbol_master``, sector from index files.

    ``symbol_master`` keeps duplicate versions per symbol and has no sector, and
    its sort key contains ``ingest_time`` so re-inserting would not replace rows.
    This table is keyed on ``symbol`` so re-runs replace cleanly. Sector is only
    known for symbols that appear in a loaded index (NSE's Industry column).
    """
    client = _client()
    client.command(PROFILE_DDL)
    # the quote-derived sector table lives in the financeindia flow; make sure it exists
    from champion.orchestration.flows.financeindia_flow import DDL as _FI_DDL

    client.command(_FI_DDL["nse_security_profile"])
    client.command(
        "ALTER TABLE instrument_profile ADD COLUMN IF NOT EXISTS has_financials UInt8 DEFAULT 0"
    )
    client.command(
        """
        INSERT INTO instrument_profile
            (symbol, company_name, isin, sector, sector_source, ingest_time, has_financials)
        SELECT m.symbol, m.company_name, m.isin, coalesce(s.sector, q.sector),
               multiIf(s.sector IS NOT NULL, 'nse_index_industry',
                       q.sector IS NOT NULL, 'nse_equity_quote', NULL), now64(3),
               m.symbol IN (SELECT DISTINCT symbol FROM quarterly_financials)
        FROM (
            SELECT symbol,
                   argMaxIf(company_name, ingest_time, company_name IS NOT NULL) AS company_name,
                   argMaxIf(isin, ingest_time, isin IS NOT NULL) AS isin
            FROM symbol_master GROUP BY symbol
        ) AS m
        LEFT JOIN (
            SELECT symbol, argMaxIf(industry, effective_date, industry IS NOT NULL) AS sector
            FROM index_constituent GROUP BY symbol
        ) AS s ON s.symbol = m.symbol
        LEFT JOIN (SELECT symbol, sector FROM nse_security_profile FINAL) AS q ON q.symbol = m.symbol
        """
    )
    total = client.query("SELECT count() FROM instrument_profile FINAL").result_rows[0][0]
    with_sector = client.query(
        "SELECT count() FROM instrument_profile FINAL WHERE sector IS NOT NULL"
    ).result_rows[0][0]
    logger.info("instrument_profile_loaded", symbols=total, with_sector=with_sector)
    return {"symbols": total, "with_sector": with_sector}


FACTOR_FLOAT_COLUMNS = [
    "close_adj",
    "ret_1m",
    "ret_3m",
    "ret_6m",
    "ret_12m",
    "mom_12_1",
    "dist_52w_high",
    "volatility_1y",
    "max_1d_move",
    "max_drawdown_1y",
    "sma_50",
    "sma_200",
    "avg_value_20d",
    "ttm_eps",
    "ttm_revenue",
    "ttm_profit",
    "revenue_yoy",
    "profit_yoy",
    "eps_yoy",
    "net_margin_chg_yoy",
    "net_margin",
    "operating_margin",
    "debt_to_equity",
    "roe_ttm",
    "market_cap_cr",
    "pb",
    "pe_ttm",
    "earnings_yield",
    "promoter_pct",
    "promoter_chg_qoq",
    "net_deal_value_90d",
    "quality_score",
    "value_score",
    "momentum_score",
    "ownership_score",
    "blend_score",
]
FACTOR_DATE_COLUMNS = ["price_date", "latest_period", "latest_filing_date", "holding_quarter"]
FACTOR_INT_COLUMNS = ["quarters_contiguous", "deals_90d"]
FACTOR_BOOL_COLUMNS = ["above_sma_200", "in_universe"]

FACTOR_DDL = f"""
CREATE TABLE IF NOT EXISTS factor_snapshot (
    as_of Date,
    symbol String,
    statement_basis LowCardinality(Nullable(String)),
    {", ".join(f"{c} Nullable(Date)" for c in FACTOR_DATE_COLUMNS)},
    {", ".join(f"{c} Nullable(Float64)" for c in FACTOR_FLOAT_COLUMNS)},
    {", ".join(f"{c} Nullable(Int32)" for c in FACTOR_INT_COLUMNS)},
    {", ".join(f"{c} Nullable(UInt8)" for c in FACTOR_BOOL_COLUMNS)},
    ingest_time DateTime64(3, 'UTC')
) ENGINE = ReplacingMergeTree(ingest_time) ORDER BY (as_of, symbol)
"""

_FIN_COLS = [
    "symbol",
    "period_end_date",
    "statement_type",
    "period_type",
    "filing_date",
    "revenue_from_operations",
    "profit_loss_for_period",
    "basic_earnings_loss_per_share_from_continuing_operations",
    "operating_margin",
    "net_margin",
    "equity",
    "debt_to_equity_ratio",
    "paid_up_value_of_equity_share_capital",
    "face_value_of_equity_share_capital",
]


def _group(rows: list[tuple], cols: list[str]) -> dict[str, list[dict[str, Any]]]:
    grouped: dict[str, list[dict[str, Any]]] = {}
    for row in rows:
        record = dict(zip(cols, row, strict=True))
        grouped.setdefault(record["symbol"], []).append(record)
    return grouped


@flow(name="factor-snapshot-etl")
def factors_flow(as_of: date | None = None, force: bool = False) -> dict[str, Any]:
    """Compute one decision-factor row per symbol as of a trading day.

    Idempotent: a date that already has a snapshot is skipped unless ``force``.
    Financial inputs are limited to filings filed on or before ``as_of`` and prices
    are split/bonus adjusted, so a snapshot never uses information from its future.
    """
    client = _client()
    client.command(FACTOR_DDL)
    latest = client.query("SELECT max(TradDt) FROM normalized_equity_ohlc").result_rows[0][0]
    as_of = as_of or latest
    if not force:
        existing = client.query(
            "SELECT count() FROM factor_snapshot WHERE as_of = {d:Date}", {"d": as_of}
        ).result_rows[0][0]
        if existing:
            logger.info("factor_snapshot_exists", as_of=str(as_of), rows=existing)
            return {"status": "skipped_existing", "as_of": str(as_of), "rows": existing}

    price_rows = client.query(
        "SELECT TckrSymb, TradDt, argMax(ClsPric, ingest_time), argMax(TtlTrfVal, ingest_time), "
        "argMax(ISIN, ingest_time) "
        "FROM normalized_equity_ohlc WHERE SctySrs = 'EQ' AND ClsPric IS NOT NULL "
        "AND TradDt BETWEEN {lo:Date} AND {hi:Date} GROUP BY TckrSymb, TradDt",
        {"lo": as_of - timedelta(days=460), "hi": as_of},
    ).result_rows
    px = pl.DataFrame(
        price_rows, schema=["symbol", "trade_date", "close", "value", "isin"], orient="row"
    )
    # Company shares have ISINs starting INE; ETF/fund units (INF...) are not stock-picking candidates.
    is_equity = {
        sym: bool(isin and str(isin).startswith("INE"))
        for sym, isin in px.sort("trade_date")
        .group_by(["symbol"], maintain_order=True)
        .agg(pl.col("isin").last())
        .iter_rows()
    }
    adjusted, report = apply_adjustments(px, load_adjustment_events(client))
    prices: list[dict[str, Any]] = []
    for key, frame in adjusted.sort("trade_date").group_by(["symbol"], maintain_order=True):
        prices.append(
            price_factors(
                key[0],
                frame["trade_date"].to_list(),
                frame["adj_close"].to_list(),
                frame["value"].to_list(),
            )
        )
    for p in prices:
        p["is_equity"] = is_equity.get(p["symbol"], False)
    close_by_symbol = {p["symbol"]: p.get("close_adj") for p in prices}
    raw_close = dict(
        px.sort("trade_date")
        .group_by(["symbol"], maintain_order=True)
        .agg(pl.col("close").last())
        .iter_rows()
    )

    fin = _group(
        client.query(
            f"SELECT {', '.join(_FIN_COLS)} FROM quarterly_financials FINAL "
            "WHERE period_type = 'QUARTERLY' AND filing_date <= {d:Date} "
            "AND period_end_date >= {lo:Date}",
            {"d": as_of, "lo": as_of - timedelta(days=1100)},
        ).result_rows,
        _FIN_COLS,
    )
    # Valuation needs today's unadjusted price against per-share figures reported today.
    fundamentals = [
        fundamental_factors(sym, rows, raw_close.get(sym) or close_by_symbol.get(sym), as_of)
        for sym, rows in fin.items()
    ]
    own_cols = ["symbol", "quarter_end_date", "filing_date", "promoter_shareholding_percent"]
    ownership = [
        ownership_factors(sym, rows, as_of)
        for sym, rows in _group(
            client.query(
                f"SELECT {', '.join(own_cols)} FROM shareholding_pattern FINAL "
                "WHERE quarter_end_date >= {lo:Date}",
                {"lo": as_of - timedelta(days=400)},
            ).result_rows,
            own_cols,
        ).items()
    ]
    deal_cols = ["symbol", "deal_date", "quantity", "avg_price", "transaction_type"]
    deals = deal_flow(
        (
            dict(zip(deal_cols, r, strict=True))
            for r in client.query(
                f"SELECT {', '.join(deal_cols)} FROM bulk_block_deals "
                "WHERE deal_date > {lo:Date} AND deal_date <= {hi:Date}",
                {"lo": as_of - timedelta(days=90), "hi": as_of},
            ).result_rows
        ),
        as_of,
    )
    snap = assemble_snapshot(as_of, prices, fundamentals, ownership, deals)
    cols = [
        "as_of",
        "symbol",
        "statement_basis",
        *FACTOR_DATE_COLUMNS,
        *FACTOR_FLOAT_COLUMNS,
        *FACTOR_INT_COLUMNS,
        *FACTOR_BOOL_COLUMNS,
    ]
    for col in cols:
        if col not in snap.columns:
            snap = snap.with_columns(pl.lit(None).alias(col))
    rows = []
    for rec in snap.select(cols).iter_rows(named=True):
        clean = {}
        for k, v in rec.items():
            if isinstance(v, float) and v != v or v in (float("inf"), float("-inf")):
                v = None
            elif isinstance(v, bool):
                v = int(v)
            clean[k] = v
        rows.append(clean)
    now = datetime.now(UTC).replace(tzinfo=None)
    client.insert(
        "factor_snapshot",
        [[r[c] for c in cols] + [now] for r in rows],
        column_names=[*cols, "ingest_time"],
    )
    universe = int(snap["in_universe"].sum())
    logger.info("factor_snapshot_loaded", as_of=str(as_of), rows=len(rows), universe=universe)
    return {
        "status": "loaded",
        "as_of": str(as_of),
        "rows": len(rows),
        "universe": universe,
        "splits_applied": len(report.applied),
        "splits_rejected": len(report.rejected),
    }
