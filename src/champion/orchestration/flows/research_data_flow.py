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
    out = compute_indicator_frame(df).filter(pl.col("trade_date") >= cutoff)
    skipped = 0
    if not full_refresh:
        # Indicators for past dates depend only on history, so only newer days are inserted.
        last = pl.DataFrame(
            client.query(
                "SELECT symbol, max(trade_date) AS last_date FROM features_equity_indicators GROUP BY symbol"
            ).result_rows,
            schema={"symbol": pl.Utf8, "last_date": pl.Date},
            orient="row",
        )
        before = len(out)
        out = (
            out.join(last, on="symbol", how="left")
            .filter(pl.col("last_date").is_null() | (pl.col("trade_date") > pl.col("last_date")))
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
        [pl.lit(now).alias("feature_timestamp"), pl.lit("v2").alias("feature_version")]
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
    client.command(
        "ALTER TABLE instrument_profile ADD COLUMN IF NOT EXISTS has_financials UInt8 DEFAULT 0"
    )
    client.command(
        """
        INSERT INTO instrument_profile
            (symbol, company_name, isin, sector, sector_source, ingest_time, has_financials)
        SELECT m.symbol, m.company_name, m.isin, s.sector,
               if(s.sector IS NULL, NULL, 'nse_index_industry'), now64(3),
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
        """
    )
    total = client.query("SELECT count() FROM instrument_profile FINAL").result_rows[0][0]
    with_sector = client.query(
        "SELECT count() FROM instrument_profile FINAL WHERE sector IS NOT NULL"
    ).result_rows[0][0]
    logger.info("instrument_profile_loaded", symbols=total, with_sector=with_sector)
    return {"symbols": total, "with_sector": with_sector}
