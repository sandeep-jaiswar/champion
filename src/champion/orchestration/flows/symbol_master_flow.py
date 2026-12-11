"""Prefect flow for NSE Symbol Master (EQUITY_L) ETL pipeline."""

from __future__ import annotations

import os
import time
from datetime import UTC, date, datetime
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
from champion.scrapers.nse.symbol_master import SymbolMasterScraper

logger = structlog.get_logger()

MLFLOW_TRACKING_URI = os.getenv("MLFLOW_TRACKING_URI", "file:./mlruns")
mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)


@task(name="scrape-symbol-master", retries=2, retry_delay_seconds=30)
def scrape_symbol_master_task(dry_run: bool = False) -> Path:
    """Download NSE EQUITY_L.csv symbol master file via SymbolMasterScraper."""
    scraper = SymbolMasterScraper()
    scraper.scrape(dry_run=dry_run)
    csv_path = config.storage.data_dir / "EQUITY_L.csv"
    if not csv_path.exists():
        raise FileNotFoundError(f"Expected symbol master CSV at {csv_path}")
    return csv_path


@task(name="parse-symbol-master")
def parse_symbol_master_task(
    csv_path: Path,
    exchange: str = "NSE",
    effective_date: date | None = None,
) -> pl.DataFrame:
    """Parse and normalize NSE EQUITY_L.csv into canonical symbol_master Polars DataFrame."""
    eff_date = effective_date or date.today()
    pdf = pd.read_csv(csv_path)
    pdf.rename(columns=lambda c: c.strip() if isinstance(c, str) else c, inplace=True)

    column_map = {
        "SYMBOL": "symbol",
        "NAME OF COMPANY": "company_name",
        "SERIES": "series",
        "DATE OF LISTING": "listing_date",
        "FACE VALUE": "face_value",
        "ISIN NUMBER": "isin",
        "PAID UP VALUE": "paid_up_value",
        "MARKET LOT": "lot_size",
    }
    existing_map = {k: v for k, v in column_map.items() if k in pdf.columns}
    pdf = pdf.rename(columns=existing_map)

    if "listing_date" in pdf.columns:
        try:
            pdf["listing_date"] = pd.to_datetime(
                pdf["listing_date"], format="%d-%b-%Y", errors="coerce"
            ).dt.date
        except Exception:
            pdf["listing_date"] = pd.to_datetime(pdf["listing_date"], errors="coerce").dt.date

    if "face_value" in pdf.columns:
        pdf["face_value"] = pd.to_numeric(pdf["face_value"], errors="coerce")
    if "paid_up_value" in pdf.columns:
        pdf["paid_up_value"] = pd.to_numeric(pdf["paid_up_value"], errors="coerce")
    if "lot_size" in pdf.columns:
        pdf["lot_size"] = pd.to_numeric(pdf["lot_size"], errors="coerce").astype("Int64")

    if "exchange" not in pdf.columns:
        pdf["exchange"] = exchange
    if "valid_from" not in pdf.columns:
        pdf["valid_from"] = eff_date.isoformat()

    now_utc = datetime.now(UTC)
    if "ingest_time" not in pdf.columns:
        pdf["ingest_time"] = now_utc
    if "event_time" not in pdf.columns:
        pdf["event_time"] = now_utc
    if "source" not in pdf.columns:
        pdf["source"] = "nse_symbol_master"
    if "schema_version" not in pdf.columns:
        pdf["schema_version"] = "v1"

    try:
        pldf = pl.from_pandas(pdf)
    except Exception:
        pldf = pl.read_csv(csv_path)
        if "valid_from" not in pldf.columns:
            pldf = pldf.with_columns(pl.lit(eff_date.isoformat()).alias("valid_from"))

    if "symbol" in pldf.columns:
        pldf = pldf.filter(pl.col("symbol").is_not_null() & (pl.col("symbol") != ""))

    logger.info("symbol_master_parsed", rows=len(pldf), path=str(csv_path))
    return pldf


@task(name="write-symbol-master-parquet")
def write_symbol_master_parquet_task(
    df: pl.DataFrame,
    output_base_path: str | None = None,
    effective_date: date | None = None,
) -> str:
    """Write normalized symbol master DataFrame to Parquet."""
    if df is None or len(df) == 0:
        return ""

    eff_date = effective_date or date.today()
    base_path = Path(output_base_path) if output_base_path else (config.storage.data_dir / "lake")
    target_dir = base_path / "raw" / "symbol_master" / f"date={eff_date.isoformat()}"
    target_dir.mkdir(parents=True, exist_ok=True)
    parquet_path = target_dir / "symbol_master.parquet"
    df.write_parquet(parquet_path, compression="snappy")
    logger.info("symbol_master_parquet_written", path=str(parquet_path), rows=len(df))
    return str(parquet_path)


@task(name="load-symbol-master-clickhouse")
def load_symbol_master_clickhouse_task(parquet_path: str) -> dict[str, Any]:
    """Load symbol master Parquet into ClickHouse symbol_master table."""
    if not parquet_path:
        return {"table": "symbol_master", "total_rows": 0}

    from champion.warehouse.clickhouse.batch_loader import ClickHouseLoader

    loader = ClickHouseLoader()
    loader.connect()
    try:
        source_dir = str(Path(parquet_path).parent)
        return loader.load_parquet_files(table="symbol_master", source_path=source_dir)
    finally:
        loader.disconnect()


@flow(
    name="symbol-master-etl",
    description="ETL flow for NSE EQUITY_L symbol master ingestion",
    log_prints=True,
)
def symbol_master_etl_flow(
    output_base_path: str | None = None,
    load_to_clickhouse: bool = True,
    dry_run: bool = False,
    effective_date: date | None = None,
) -> dict[str, Any]:
    """Complete ETL flow for NSE Symbol Master (EQUITY_L) ingestion.

    Args:
        output_base_path: Base output path (defaults to data/lake).
        load_to_clickhouse: Whether to load results into ClickHouse.
        dry_run: If True, skip ClickHouse load.
        effective_date: Effective date partition (defaults to today).

    Returns:
        Dictionary with csv_path, parquet_file, rows_parsed, and ClickHouse load stats.
    """
    flow_start = time.time()
    eff_date = effective_date or date.today()

    logger.info(
        "starting_symbol_master_etl_flow",
        effective_date=str(eff_date),
        load_to_clickhouse=load_to_clickhouse,
        dry_run=dry_run,
    )

    mlflow.set_experiment("symbol-master-etl")
    with mlflow.start_run(run_name=f"symbol-master-{eff_date.isoformat()}"):
        mlflow.log_param("effective_date", str(eff_date))
        mlflow.log_param("load_to_clickhouse", load_to_clickhouse)
        mlflow.log_param("dry_run", dry_run)

        csv_path = scrape_symbol_master_task(dry_run=dry_run)
        df = parse_symbol_master_task(csv_path=csv_path, effective_date=eff_date)
        mlflow.log_metric("rows_parsed", len(df))

        parquet_file = write_symbol_master_parquet_task(
            df=df,
            output_base_path=output_base_path,
            effective_date=eff_date,
        )

        load_stats: dict[str, Any] | None = None
        if load_to_clickhouse and not dry_run and parquet_file:
            load_stats = load_symbol_master_clickhouse_task(parquet_path=parquet_file)
            mlflow.log_metric("clickhouse_rows_loaded", load_stats.get("total_rows", 0))

        duration = time.time() - flow_start
        mlflow.log_metric("flow_duration_seconds", duration)
        mlflow.log_param("status", "success")

        summary = {
            "status": "success",
            "effective_date": str(eff_date),
            "csv_path": str(csv_path),
            "parquet_file": parquet_file,
            "rows_parsed": len(df),
            "load_stats": load_stats,
            "duration_seconds": duration,
        }
        logger.info("symbol_master_etl_flow_complete", **summary)
        return summary
