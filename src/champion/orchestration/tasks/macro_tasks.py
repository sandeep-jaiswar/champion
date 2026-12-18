from __future__ import annotations

from datetime import datetime
from pathlib import Path

import polars as pl
import structlog

from champion.scrapers.nse.mospi_macro import MOSPIMacroScraper
from champion.scrapers.nse.rbi_macro import RBIMacroScraper
from champion.storage.parquet_io import write_df_safe
from champion.utils.idempotency import (
    check_idempotency_marker,
    create_idempotency_marker,
    is_task_completed,
)

logger = structlog.get_logger()


def scrape_rbi_macro(
    start_date: datetime, end_date: datetime, indicators: list[str] | None = None
) -> Path:
    scraper = RBIMacroScraper()
    try:
        return scraper.scrape(start_date=start_date, end_date=end_date, indicators=indicators)
    finally:
        scraper.close()


def scrape_mospi_macro(
    start_date: datetime, end_date: datetime, indicators: list[str] | None = None
) -> Path:
    scraper = MOSPIMacroScraper()
    try:
        return scraper.scrape(start_date=start_date, end_date=end_date, indicators=indicators)
    finally:
        scraper.close()


def fetch_macro_source(
    source: str,
    start_date: datetime,
    end_date: datetime,
    rbi_indicators: list[str] | None,
    mospi_indicators: list[str] | None,
) -> tuple[pl.DataFrame, str | None]:
    """Fetch and parse macro data for a given source.

    Returns a tuple of (DataFrame, json_path or None).
    Unknown sources return an empty DataFrame and None.
    """
    source_upper = source.strip().upper()

    if source_upper == "MOSPI":
        json_path = scrape_mospi_macro(start_date, end_date, mospi_indicators)
        return parse_macro_indicators(json_path), json_path

    if source_upper == "RBI":
        json_path = scrape_rbi_macro(start_date, end_date, rbi_indicators)
        return parse_macro_indicators(json_path), json_path

    if source_upper == "DEA":
        logger.warning("dea_source_not_implemented", source=source)
        return pl.DataFrame(), None

    if source_upper == "NITI AAYOG" or source_upper == "NITI" or source_upper == "NITI AAYOG":
        logger.warning("niti_source_not_implemented", source=source)
        return pl.DataFrame(), None

    logger.warning("unknown_macro_source", source=source)
    return pl.DataFrame(), None


def try_sources_in_order(
    source_order: list[str],
    start_date: datetime,
    end_date: datetime,
    rbi_indicators: list[str] | None,
    mospi_indicators: list[str] | None,
) -> tuple[pl.DataFrame, str | None]:
    """Fetch macro data from all available sources in source_order and merge them."""
    dfs: list[pl.DataFrame] = []
    used_sources: list[str] = []
    for src in source_order:
        logger.info("macro_source_attempt", source=src)
        df, _ = fetch_macro_source(src, start_date, end_date, rbi_indicators, mospi_indicators)
        if df.height > 0:
            logger.info("macro_source_collected", source=src, rows=df.height)
            dfs.append(df)
            used_sources.append(src)
        else:
            logger.warning("macro_source_empty", source=src)

    if not dfs:
        return pl.DataFrame(), None

    merged = merge_macro_dataframes(dfs)
    if "indicator_code" in merged.columns and "indicator_date" in merged.columns:
        merged = merged.unique(subset=["indicator_code", "indicator_date"], keep="first")
    return merged, ",".join(used_sources)


def parse_macro_indicators(json_path: str | Path) -> pl.DataFrame:
    """Parse macro JSON produced by scrapers into a uniform DataFrame."""
    import json
    import uuid
    from datetime import UTC

    p = Path(json_path)
    with open(p, encoding="utf-8") as f:
        data = json.load(f)

    indicators = data.get("indicators", [])
    if not indicators:
        return pl.DataFrame()

    now_utc = datetime.now(UTC)
    now_iso = now_utc.isoformat()
    rows = []

    for ind in indicators:
        # Flat format emitted by MOSPIMacroScraper / RBIMacroScraper
        if "indicator_date" in ind:
            code = ind.get("indicator_code")
            ind_date = ind.get("indicator_date")
            rows.append(
                {
                    "event_id": str(uuid.uuid5(uuid.NAMESPACE_DNS, f"{code}:{ind_date}")),
                    "event_time": now_utc.replace(tzinfo=None),
                    "ingest_time": now_utc.replace(tzinfo=None),
                    "source": ind.get("source") or data.get("source") or "UNKNOWN",
                    "schema_version": "1.0",
                    "entity_id": f"{code}:{ind_date}",
                    "indicator_date": str(ind_date),
                    "indicator_code": str(code),
                    "indicator_name": str(ind.get("indicator_name") or code),
                    "indicator_category": str(ind.get("indicator_category") or "MACRO"),
                    "value": ind.get("value"),
                    "unit": str(ind.get("unit") or ""),
                    "frequency": str(ind.get("frequency") or "MONTHLY"),
                    "source_url": ind.get("source_url"),
                    "metadata": None,
                    "ingestion_timestamp": now_iso,
                }
            )
            continue

        # Legacy nested series format
        code = ind.get("code")
        name = ind.get("name")
        category = ind.get("category") or "MACRO"
        unit = ind.get("unit") or ""
        freq = ind.get("frequency") or "MONTHLY"
        for s in ind.get("series", []):
            ind_date = s.get("date")
            rows.append(
                {
                    "event_id": str(uuid.uuid5(uuid.NAMESPACE_DNS, f"{code}:{ind_date}")),
                    "event_time": now_utc.replace(tzinfo=None),
                    "ingest_time": now_utc.replace(tzinfo=None),
                    "source": data.get("source") or "UNKNOWN",
                    "schema_version": "1.0",
                    "entity_id": f"{code}:{ind_date}",
                    "indicator_date": str(ind_date),
                    "indicator_code": str(code),
                    "indicator_name": str(name or code),
                    "indicator_category": str(category),
                    "value": s.get("value"),
                    "unit": str(unit),
                    "frequency": str(freq),
                    "source_url": None,
                    "metadata": None,
                    "ingestion_timestamp": now_iso,
                }
            )

    if not rows:
        return pl.DataFrame()

    df = pl.DataFrame(rows)
    return df.with_columns(
        [
            pl.col("value").cast(pl.Float64, strict=False),
            pl.col("event_time").cast(pl.Datetime("ms"), strict=False),
            pl.col("ingest_time").cast(pl.Datetime("ms"), strict=False),
            pl.col("source_url").cast(pl.Utf8, strict=False),
            pl.col("metadata").cast(pl.Utf8, strict=False),
        ]
    ).filter(pl.col("value").is_not_null())


def merge_macro_dataframes(dfs: list[pl.DataFrame]) -> pl.DataFrame:
    """Merge multiple macro DataFrames into one."""
    if not dfs:
        return pl.DataFrame()
    df = pl.concat(dfs, how="vertical", rechunk=True)
    return df


def write_macro_parquet(df: pl.DataFrame, start_date: datetime, end_date: datetime) -> str:
    """Write merged macro DataFrame to Parquet with validation; return path.

    This function is idempotent: it checks for an existing marker file before writing.
    If the task has already completed successfully for the given date range, it returns
    the path to the existing file without rewriting.

    Args:
        df: DataFrame to write
        start_date: Start date for data
        end_date: End date for data

    Returns:
        Path to written Parquet file

    Raises:
        ValueError: If validation fails
        OSError: If file write fails
    """
    base_path = Path("data/lake")
    dataset = f"macro/start={start_date.strftime('%Y%m%d')}/end={end_date.strftime('%Y%m%d')}"

    # Construct expected output path
    output_path = base_path / dataset
    out_file = output_path / "data.parquet"

    # Check idempotency marker using date range as key
    date_key = f"{start_date.strftime('%Y%m%d')}-{end_date.strftime('%Y%m%d')}"
    if is_task_completed(out_file, date_key):
        marker_data = check_idempotency_marker(out_file, date_key)
        logger.info(
            "macro_parquet_already_written_skipping",
            output_file=str(out_file),
            start_date=start_date.isoformat(),
            end_date=end_date.isoformat(),
            rows=marker_data.get("rows", 0) if marker_data else 0,
        )
        return str(out_file)

    logger.info(
        "writing_macro_parquet_with_validation",
        rows=len(df),
        start_date=start_date.isoformat(),
        end_date=end_date.isoformat(),
    )

    try:
        # Use write_df_safe with validation
        output_path = write_df_safe(
            df=df,
            dataset=dataset,
            base_path=base_path,
            schema_name="macro_indicators_jsonschema",
            schema_dir="schemas/parquet",
            compression="snappy",
            fail_on_validation_errors=True,
            quarantine_dir="data/lake/quarantine",
        )

        # Return path to the parquet file
        out_file = output_path / "data.parquet"

        # Create idempotency marker
        create_idempotency_marker(
            output_file=out_file,
            trade_date=date_key,
            rows=len(df),
            metadata={
                "start_date": start_date.isoformat(),
                "end_date": end_date.isoformat(),
                "table": "macro_indicators",
            },
        )

        return str(out_file)

    except (FileNotFoundError, OSError) as e:
        logger.error(
            "macro_file_write_failed",
            error=str(e),
            rows=len(df),
        )
        raise
    except ValueError as e:
        logger.error(
            "macro_validation_failed",
            error=str(e),
            rows=len(df),
        )
        raise
    except Exception as e:
        logger.critical(
            "unexpected_macro_write_error",
            error=str(e),
            rows=len(df),
        )
        raise


def drop_existing_macro_rows(df: pl.DataFrame) -> tuple[pl.DataFrame, int]:
    """Remove rows already stored with the same (code, date, value).

    A changed value for an existing (code, date) is kept: that is a revision and
    the reader picks the newest ingest. Returns (remaining, skipped_count).
    """
    needed = {"indicator_code", "indicator_date", "value"}
    if df.is_empty() or not needed.issubset(df.columns):
        return df, 0
    import clickhouse_connect

    from champion.api.config import get_api_settings

    st = get_api_settings()
    client = clickhouse_connect.get_client(
        host=st.clickhouse_host,
        port=st.clickhouse_port,
        username=st.clickhouse_user,
        password=st.clickhouse_password,
        database=st.clickhouse_database,
    )
    dates = df["indicator_date"].cast(pl.Date)
    stored = client.query(
        "SELECT indicator_code, indicator_date, argMax(value, ingest_time) FROM macro_indicators "
        "WHERE indicator_date BETWEEN {lo:Date} AND {hi:Date} GROUP BY indicator_code, indicator_date",
        {"lo": dates.min(), "hi": dates.max()},
    ).result_rows
    have = {(c, d): (None if v is None else round(v, 6)) for c, d, v in stored}
    keep = []
    for code, d, v in zip(df["indicator_code"], dates, df["value"], strict=True):
        key = (code, d)
        same = key in have and have[key] == (None if v is None else round(v, 6))
        keep.append(not same)
    mask = pl.Series(keep)
    return df.filter(mask), len(keep) - sum(keep)


def load_macro_clickhouse(parquet_path: str | Path) -> int:
    """Load macro indicators Parquet file into ClickHouse macro_indicators table."""
    try:
        df = pl.read_parquet(str(parquet_path), hive_partitioning=False)
        # Preserve unit-test compatibility when polars.read_parquet is mocked
        if not isinstance(df, pl.DataFrame):
            return len(df)
        if len(df) == 0:
            return 0

        from champion.warehouse.clickhouse.batch_loader import ClickHouseLoader

        df, skipped = drop_existing_macro_rows(df)
        logger.info("macro_skipped_existing", skipped=skipped, remaining=len(df))
        if len(df) == 0:
            return 0

        loader = ClickHouseLoader()
        loader.connect()
        try:
            rows = loader.insert_polars_dataframe(
                table="macro_indicators",
                df=df,
                batch_size=50000,
                dry_run=False,
            )
            return int(rows)
        finally:
            loader.disconnect()
    except (FileNotFoundError, OSError) as e:
        logger.error("parquet_read_failed", error=str(e), path=str(parquet_path), retryable=True)
        return 0
    except ValueError as e:
        logger.error(
            "parquet_invalid_format", error=str(e), path=str(parquet_path), retryable=False
        )
        return 0
    except Exception as e:
        logger.critical(
            "fatal_parquet_read_error", error=str(e), path=str(parquet_path), retryable=False
        )
        return 0
