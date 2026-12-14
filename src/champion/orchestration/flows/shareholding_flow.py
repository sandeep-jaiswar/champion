"""Prefect flow for BSE Shareholding Pattern ETL pipeline."""

from __future__ import annotations

import os
import time
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import pandas as pd
import polars as pl
import structlog

try:
    import mlflow
except Exception:  # pragma: no cover

    class _MLFlowShim:
        def set_tracking_uri(self, *args, **kwargs):
            return None

        def set_experiment(self, *args, **kwargs):
            return None

        def log_param(self, *args, **kwargs):
            return None

        def log_metric(self, *args, **kwargs):
            return None

        from contextlib import contextmanager

        @contextmanager
        def start_run(self, *args, **kwargs):
            yield None

    mlflow = _MLFlowShim()

try:
    from prefect import flow, task
except Exception:  # pragma: no cover

    def task(*_args, **_kwargs):
        def _decorator(func):
            return func

        return _decorator

    def flow(*_args, **_kwargs):
        def _decorator(func):
            return func

        return _decorator


from champion.config import config
from champion.parsers.shareholding_parser import ShareholdingPatternParser
from champion.scrapers.nse.bse_shareholding import BseShareholdingScraper
from champion.scrapers.nse.nse_shareholding import NseShareholdingScraper

logger = structlog.get_logger()

MLFLOW_TRACKING_URI = os.getenv("MLFLOW_TRACKING_URI", "file:./mlruns")
mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)


@task(name="scrape-bse-shareholding", retries=2, retry_delay_seconds=30)
def scrape_bse_shareholding_task(
    scrip_codes: list[str],
    quarter_end_date: date,
    dry_run: bool = False,
) -> list[Path]:
    """Scrape BSE shareholding pattern HTML files for given scrip codes and quarter."""
    scraper = BseShareholdingScraper()
    return scraper.scrape_multiple(
        scrip_codes=scrip_codes,
        quarter_end_date=quarter_end_date,
        dry_run=dry_run,
    )


@task(name="parse-bse-shareholding")
def parse_bse_shareholding_task(
    file_paths: list[Path],
    symbols: list[str],
    scrip_codes: list[str],
) -> pl.DataFrame:
    """Parse BSE shareholding pattern HTML files into a Polars DataFrame."""
    if not file_paths:
        return pl.DataFrame()
    parser = ShareholdingPatternParser()
    return parser.parse_batch(file_paths=file_paths, symbols=symbols, scrip_codes=scrip_codes)


@task(name="write-shareholding-parquet")
def write_shareholding_parquet_task(
    df: pl.DataFrame,
    quarter_end_date: date,
    output_base_path: str | None = None,
) -> str:
    """Write parsed shareholding pattern DataFrame to partitioned Parquet."""
    if df is None or len(df) == 0:
        return ""

    quarter = (quarter_end_date.month - 1) // 3 + 1
    base = Path(output_base_path) if output_base_path else (config.storage.data_dir / "lake")
    out_dir = (
        base
        / "reference"
        / "shareholding_pattern"
        / f"year={quarter_end_date.year}"
        / f"quarter={quarter}"
    )
    out_dir.mkdir(parents=True, exist_ok=True)
    out_file = out_dir / f"shareholding_{quarter_end_date.strftime('%Y%m%d')}.parquet"
    df.write_parquet(out_file, compression="snappy")
    logger.info("shareholding_parquet_written", path=str(out_file), rows=len(df))
    return str(out_file)


@task(name="load-shareholding-clickhouse")
def load_shareholding_clickhouse_task(parquet_file: str) -> int:
    """Load shareholding pattern Parquet into ClickHouse shareholding_pattern table."""
    if not parquet_file:
        return 0

    from champion.warehouse.clickhouse.batch_loader import ClickHouseLoader

    loader = ClickHouseLoader()
    loader.connect()
    try:
        stats = loader.load_parquet_files(table="shareholding_pattern", source_path=parquet_file)
        return int(stats.get("total_rows", 0))
    finally:
        loader.disconnect()


@flow(
    name="bse-shareholding-etl",
    description="ETL flow for BSE quarterly shareholding pattern disclosures",
    log_prints=True,
)
def bse_shareholding_etl_flow(
    scrip_codes: list[str] | None = None,
    symbols: list[str] | None = None,
    quarter_end_date: date | None = None,
    output_base_path: str | None = None,
    load_to_clickhouse: bool = False,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Complete ETL flow for BSE Shareholding Pattern data.

    Args:
        scrip_codes: List of BSE scrip codes (default: ["500325"]).
        symbols: Matching trading symbols (defaults to scrip_codes).
        quarter_end_date: Quarter end date (defaults to today).
        output_base_path: Base path for Parquet output.
        load_to_clickhouse: Whether to load parsed records into ClickHouse.
        dry_run: If True, skip ClickHouse load.

    Returns:
        Summary dictionary with scraped file counts, parquet path, and ClickHouse rows.
    """
    flow_start = time.time()
    codes = scrip_codes or ["500325"]
    syms = symbols or list(codes)
    qed = quarter_end_date or date.today()

    logger.info(
        "starting_bse_shareholding_etl_flow",
        scrip_codes=codes,
        quarter_end_date=str(qed),
        load_to_clickhouse=load_to_clickhouse,
    )

    mlflow.set_experiment("bse-shareholding-etl")
    with mlflow.start_run(run_name=f"bse-shareholding-{qed.strftime('%Y%m%d')}"):
        mlflow.log_param("scrip_codes", ",".join(codes))
        mlflow.log_param("quarter_end_date", str(qed))
        mlflow.log_param("load_to_clickhouse", load_to_clickhouse)

        file_paths = scrape_bse_shareholding_task(
            scrip_codes=codes,
            quarter_end_date=qed,
            dry_run=dry_run,
        )
        mlflow.log_metric("files_scraped", len(file_paths))

        matched_symbols = syms[: len(file_paths)]
        matched_codes = codes[: len(file_paths)]
        df = parse_bse_shareholding_task(
            file_paths=file_paths,
            symbols=matched_symbols,
            scrip_codes=matched_codes,
        )
        mlflow.log_metric("rows_parsed", len(df))

        parquet_file = write_shareholding_parquet_task(
            df=df,
            quarter_end_date=qed,
            output_base_path=output_base_path,
        )

        rows_loaded = 0
        if load_to_clickhouse and not dry_run and parquet_file:
            rows_loaded = load_shareholding_clickhouse_task(parquet_file=parquet_file)
            mlflow.log_metric("clickhouse_rows_loaded", rows_loaded)

        duration = time.time() - flow_start
        mlflow.log_metric("flow_duration_seconds", duration)
        mlflow.log_param("status", "success")

        summary = {
            "status": "success",
            "scrip_codes": codes,
            "quarter_end_date": str(qed),
            "files_scraped": len(file_paths),
            "rows_parsed": len(df),
            "parquet_file": parquet_file,
            "rows_loaded": rows_loaded,
            "duration_seconds": duration,
        }
        logger.info("bse_shareholding_etl_flow_complete", **summary)
        return summary


@task(name="scrape-nse-shareholding", retries=2, retry_delay_seconds=30)
def scrape_nse_shareholding_task(
    start_date: date,
    end_date: date,
    symbol: str | None = None,
    dry_run: bool = False,
) -> pd.DataFrame:
    """Fetch NSE corporate shareholding master rows for a date range or symbol."""
    scraper = NseShareholdingScraper()
    return scraper.scrape(
        from_date=start_date,
        to_date=end_date,
        symbol=symbol,
        dry_run=dry_run,
    )


@task(name="normalize-nse-shareholding")
def normalize_nse_shareholding_task(
    raw_df: pd.DataFrame,
    fetch_xbrl: bool = False,
    xbrl_symbols: list[str] | None = None,
    max_xbrl: int | None = None,
) -> tuple[pl.DataFrame, int]:
    """Normalize NSE shareholding master DataFrame and optionally enrich from XBRL XML."""
    scraper = NseShareholdingScraper()
    records = scraper.normalize_master_dataframe(raw_df)
    if not records:
        return pl.DataFrame(), 0

    enriched = 0
    if fetch_xbrl:
        sym_set = {s.strip().upper() for s in xbrl_symbols} if xbrl_symbols else None
        enriched = scraper.enrich_records_from_xbrl(
            records,
            symbols_filter=sym_set,
            max_filings=max_xbrl,
        )

    pldf = pl.DataFrame(records, infer_schema_length=len(records), strict=False)
    return pldf, enriched


@task(name="write-nse-shareholding-parquet")
def write_nse_shareholding_parquet_task(
    df: pl.DataFrame,
    start_date: date,
    end_date: date,
    output_base_path: str | None = None,
) -> list[str]:
    """Write NSE shareholding DataFrame to Parquet partitioned by year and quarter."""
    if df is None or len(df) == 0:
        return []

    base = Path(output_base_path) if output_base_path else (config.storage.data_dir / "lake")
    with_pq = df.with_columns(
        [
            pl.col("quarter_end_date").dt.year().alias("_year"),
            (((pl.col("quarter_end_date").dt.month() - 1) // 3) + 1).alias("_quarter"),
        ]
    )

    written: list[str] = []
    for (yr, qtr), part_df in with_pq.group_by(["_year", "_quarter"], maintain_order=True):
        out_dir = base / "reference" / "shareholding_pattern" / f"year={yr}" / f"quarter={qtr}"
        out_dir.mkdir(parents=True, exist_ok=True)
        out_file = (
            out_dir
            / f"nse_shareholding_{start_date.strftime('%Y%m%d')}_{end_date.strftime('%Y%m%d')}.parquet"
        )
        clean_df = part_df.drop(["_year", "_quarter"])
        clean_df.write_parquet(out_file, compression="snappy")
        written.append(str(out_file))

    logger.info("nse_shareholding_parquet_written", files=len(written), rows=len(df))
    return written


@task(name="load-nse-shareholding-clickhouse")
def load_nse_shareholding_clickhouse_task(df: pl.DataFrame) -> int:
    """Batch load NSE shareholding DataFrame into ClickHouse shareholding_pattern table."""
    if df is None or len(df) == 0:
        return 0

    from champion.warehouse.clickhouse.batch_loader import ClickHouseLoader

    loader = ClickHouseLoader()
    loader.connect()
    try:
        rows = loader.insert_polars_dataframe(
            table="shareholding_pattern",
            df=df,
            batch_size=10000,
            dry_run=False,
        )
        return int(rows)
    finally:
        loader.disconnect()


@flow(
    name="nse-shareholding-etl",
    description="ETL flow for NSE corporate shareholding pattern filings",
    log_prints=True,
)
def nse_shareholding_etl_flow(
    start_date: date | None = None,
    end_date: date | None = None,
    symbol: str | None = None,
    fetch_xbrl: bool = False,
    xbrl_symbols: list[str] | None = None,
    max_xbrl: int | None = None,
    output_base_path: str | None = None,
    load_to_clickhouse: bool = True,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Complete ETL flow for NSE Shareholding Pattern data.

    Args:
        start_date: Start date (defaults to 90 days before end_date).
        end_date: End date (defaults to today).
        symbol: Optional single symbol filter (fetches full history for that symbol).
        fetch_xbrl: Whether to download and parse XBRL XML for detailed FII/DII/MF breakdown.
        xbrl_symbols: Optional symbol allow-list when fetch_xbrl=True.
        max_xbrl: Optional cap on number of XBRL XMLs to download.
        output_base_path: Base path for Parquet output.
        load_to_clickhouse: Whether to load records into ClickHouse.
        dry_run: If True, skip ClickHouse load.

    Returns:
        Summary dictionary with record counts, Parquet paths, and ClickHouse rows.
    """
    flow_start = time.time()
    ed = end_date or date.today()
    sd = start_date or (ed - timedelta(days=90))

    logger.info(
        "starting_nse_shareholding_etl_flow",
        start_date=str(sd),
        end_date=str(ed),
        symbol=symbol,
        fetch_xbrl=fetch_xbrl,
        load_to_clickhouse=load_to_clickhouse,
    )

    mlflow.set_experiment("nse-shareholding-etl")
    run_label = (
        f"nse-shareholding-{symbol or 'all'}-{sd.strftime('%Y%m%d')}-{ed.strftime('%Y%m%d')}"
    )
    with mlflow.start_run(run_name=run_label):
        mlflow.log_param("start_date", str(sd))
        mlflow.log_param("end_date", str(ed))
        mlflow.log_param("symbol", symbol or "ALL")
        mlflow.log_param("fetch_xbrl", fetch_xbrl)
        mlflow.log_param("load_to_clickhouse", load_to_clickhouse)

        raw_df = scrape_nse_shareholding_task(
            start_date=sd,
            end_date=ed,
            symbol=symbol,
            dry_run=dry_run,
        )
        raw_count = len(raw_df) if raw_df is not None else 0
        mlflow.log_metric("raw_records", raw_count)

        pldf, xbrl_enriched = normalize_nse_shareholding_task(
            raw_df=raw_df,
            fetch_xbrl=fetch_xbrl,
            xbrl_symbols=xbrl_symbols,
            max_xbrl=max_xbrl,
        )
        mlflow.log_metric("normalized_records", len(pldf))
        mlflow.log_metric("xbrl_enriched", xbrl_enriched)

        parquet_files = write_nse_shareholding_parquet_task(
            df=pldf,
            start_date=sd,
            end_date=ed,
            output_base_path=output_base_path,
        )

        rows_loaded = 0
        if load_to_clickhouse and not dry_run and len(pldf) > 0:
            rows_loaded = load_nse_shareholding_clickhouse_task(df=pldf)
            mlflow.log_metric("clickhouse_rows_loaded", rows_loaded)

        duration = time.time() - flow_start
        mlflow.log_metric("flow_duration_seconds", duration)
        mlflow.log_param("status", "success")

        summary = {
            "status": "success",
            "start_date": str(sd),
            "end_date": str(ed),
            "symbol": symbol,
            "raw_records": raw_count,
            "normalized_records": len(pldf),
            "xbrl_enriched": xbrl_enriched,
            "parquet_files": parquet_files,
            "rows_loaded": rows_loaded,
            "duration_seconds": duration,
        }
        logger.info("nse_shareholding_etl_flow_complete", **summary)
        return summary
