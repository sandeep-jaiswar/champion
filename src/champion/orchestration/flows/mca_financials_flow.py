"""Prefect flow for MCA/BSE financial statements ETL pipeline."""

from __future__ import annotations

import os
import time
from datetime import date, timedelta
from pathlib import Path
from typing import Any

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
from champion.parsers.quarterly_financials_parser import QuarterlyFinancialsParser
from champion.scrapers.nse.mca_financials import McaFinancialsScraper

logger = structlog.get_logger()

MLFLOW_TRACKING_URI = os.getenv("MLFLOW_TRACKING_URI", "file:./mlruns")
mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)


@task(name="scrape-mca-financials", retries=2, retry_delay_seconds=30)
def scrape_mca_financials_task(
    scrip_codes: list[str],
    from_date: date,
    to_date: date,
    dry_run: bool = False,
) -> list[Path]:
    """Scrape MCA/BSE financial statement HTML documents for given scrip codes."""
    scraper = McaFinancialsScraper()
    return scraper.scrape_multiple(
        scrip_codes=scrip_codes,
        from_date=from_date,
        to_date=to_date,
        dry_run=dry_run,
    )


@task(name="parse-mca-financials")
def parse_mca_financials_task(
    file_paths: list[Path],
    symbols: list[str],
    cins: list[str | None] | None = None,
) -> pl.DataFrame:
    """Parse downloaded MCA/BSE financial HTML files into a Polars DataFrame."""
    if not file_paths:
        return pl.DataFrame()
    parser = QuarterlyFinancialsParser()
    return parser.parse_batch(file_paths=file_paths, symbols=symbols, cins=cins)


@task(name="write-mca-financials-parquet")
def write_mca_financials_parquet_task(
    df: pl.DataFrame,
    from_date: date,
    to_date: date,
    output_base_path: str | None = None,
) -> str:
    """Write parsed MCA financials DataFrame to Parquet."""
    if df is None or len(df) == 0:
        return ""

    base = Path(output_base_path) if output_base_path else (config.storage.data_dir / "lake")
    out_dir = base / "reference" / "mca_financials" / f"year={to_date.year}"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_file = (
        out_dir
        / f"mca_financials_{from_date.strftime('%Y%m%d')}_{to_date.strftime('%Y%m%d')}.parquet"
    )
    df.write_parquet(out_file, compression="snappy")
    logger.info("mca_financials_parquet_written", path=str(out_file), rows=len(df))
    return str(out_file)


@task(name="load-mca-financials-clickhouse")
def load_mca_financials_clickhouse_task(parquet_file: str) -> int:
    """Load MCA financials Parquet file into ClickHouse quarterly_financials table."""
    if not parquet_file:
        return 0

    from champion.warehouse.clickhouse.batch_loader import ClickHouseLoader

    loader = ClickHouseLoader()
    loader.connect()
    try:
        stats = loader.load_parquet_files(table="quarterly_financials", source_path=parquet_file)
        return int(stats.get("total_rows", 0))
    finally:
        loader.disconnect()


@flow(
    name="mca-financials-etl",
    description="ETL flow for MCA/BSE corporate financial statements",
    log_prints=True,
)
def mca_financials_etl_flow(
    scrip_codes: list[str] | None = None,
    symbols: list[str] | None = None,
    from_date: date | None = None,
    to_date: date | None = None,
    cins: list[str | None] | None = None,
    output_base_path: str | None = None,
    load_to_clickhouse: bool = False,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Complete ETL flow for MCA/BSE financial statements.

    Args:
        scrip_codes: List of BSE scrip codes (default: ["500325"]).
        symbols: Matching trading symbols (defaults to scrip_codes).
        from_date: Start date (defaults to 90 days before to_date).
        to_date: End date (defaults to today).
        cins: Optional list of CINs matching scrip_codes.
        output_base_path: Base path for Parquet output.
        load_to_clickhouse: Whether to load parsed rows into ClickHouse.
        dry_run: If True, skip ClickHouse load.

    Returns:
        Summary dictionary with file counts, parquet path, and ClickHouse rows.
    """
    flow_start = time.time()
    codes = scrip_codes or ["500325"]
    syms = symbols or list(codes)
    td = to_date or date.today()
    fd = from_date or (td - timedelta(days=90))

    logger.info(
        "starting_mca_financials_etl_flow",
        scrip_codes=codes,
        from_date=str(fd),
        to_date=str(td),
        load_to_clickhouse=load_to_clickhouse,
    )

    mlflow.set_experiment("mca-financials-etl")
    with mlflow.start_run(run_name=f"mca-financials-{td.strftime('%Y%m%d')}"):
        mlflow.log_param("scrip_codes", ",".join(codes))
        mlflow.log_param("from_date", str(fd))
        mlflow.log_param("to_date", str(td))
        mlflow.log_param("load_to_clickhouse", load_to_clickhouse)

        file_paths = scrape_mca_financials_task(
            scrip_codes=codes,
            from_date=fd,
            to_date=td,
            dry_run=dry_run,
        )
        mlflow.log_metric("files_scraped", len(file_paths))

        matched_symbols = syms[: len(file_paths)]
        matched_cins = cins[: len(file_paths)] if cins else None
        df = parse_mca_financials_task(
            file_paths=file_paths,
            symbols=matched_symbols,
            cins=matched_cins,
        )
        mlflow.log_metric("rows_parsed", len(df))

        parquet_file = write_mca_financials_parquet_task(
            df=df,
            from_date=fd,
            to_date=td,
            output_base_path=output_base_path,
        )

        rows_loaded = 0
        if load_to_clickhouse and not dry_run and parquet_file:
            rows_loaded = load_mca_financials_clickhouse_task(parquet_file=parquet_file)
            mlflow.log_metric("clickhouse_rows_loaded", rows_loaded)

        duration = time.time() - flow_start
        mlflow.log_metric("flow_duration_seconds", duration)
        mlflow.log_param("status", "success")

        summary = {
            "status": "success",
            "scrip_codes": codes,
            "files_scraped": len(file_paths),
            "rows_parsed": len(df),
            "parquet_file": parquet_file,
            "rows_loaded": rows_loaded,
            "duration_seconds": duration,
        }
        logger.info("mca_financials_etl_flow_complete", **summary)
        return summary
