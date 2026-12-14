"""Prefect flow for NSE corporate actions ETL."""

from __future__ import annotations

import hashlib
import json
import os
import re
import time
from datetime import date, datetime
from pathlib import Path
from typing import Any

import mlflow
import polars as pl
import structlog
from prefect import flow, task

from champion.config import config
from champion.scrapers.nse.corporate_actions import CorporateActionsScraper
from champion.storage.parquet_io import write_df_safe

logger = structlog.get_logger()

# Ensure file-based MLflow by default
os.environ.setdefault("MLFLOW_TRACKING_URI", "file:./mlruns")

_ACTION_TYPE_PATTERNS: dict[str, list[str]] = {
    "SPLIT": [r"split", r"sub-division", r"subdivision"],
    "BONUS": [r"bonus", r"capitalisation"],
    "DIVIDEND": [r"dividend", r"\bdiv\b"],
    "RIGHTS": [r"rights"],
    "INTEREST_PAYMENT": [r"interest"],
    "EGMMEETING": [r"\begm\b", r"\bagm\b", r"meeting"],
    "DEMERGER": [r"demerger", r"de-merger"],
    "MERGER": [r"merger", r"amalgamation"],
    "BUYBACK": [r"buy-back", r"buyback"],
}


def _parse_ca_date(raw: Any) -> date | None:
    """Parse NSE corporate action date values across common string/date formats."""
    if raw is None:
        return None
    if isinstance(raw, datetime):
        return raw.date()
    if isinstance(raw, date):
        return raw
    s = str(raw).strip()
    if not s or s in ("-", "--", "NA", "N/A", "null", "None"):
        return None
    for fmt in ("%d-%b-%Y", "%d-%m-%Y", "%Y-%m-%d", "%d/%m/%Y", "%d-%B-%Y"):
        try:
            return datetime.strptime(s, fmt).date()
        except ValueError:
            continue
    return None


def _parse_action_type(purpose: str | None) -> str:
    """Classify corporate action purpose text into schema-supported action_type."""
    if not purpose:
        return "OTHER"
    p = purpose.lower()
    for action, patterns in _ACTION_TYPE_PATTERNS.items():
        for pat in patterns:
            if re.search(pat, p):
                return action
    return "OTHER"


def _parse_split_ratio(purpose: str | None) -> dict[str, int] | None:
    """Extract stock split ratio (old_shares -> new_shares) from purpose text."""
    if not purpose:
        return None
    m = re.search(
        r"rs\.?\s*(\d+(?:\.\d+)?)\s*/?\-?\s*(?:per\s*share\s*)?to\s*(?:face\s*value\s*(?:of\s*)?)?rs\.?\s*(\d+(?:\.\d+)?)",
        purpose.lower(),
    )
    if not m:
        return None
    old_fv = float(m.group(1))
    new_fv = float(m.group(2))
    if new_fv <= 0 or old_fv <= 0:
        return None
    ratio = old_fv / new_fv
    if ratio >= 1.0 and int(round(ratio)) > 0:
        return {"old_shares": 1, "new_shares": int(round(ratio))}
    inv = new_fv / old_fv
    if inv >= 1.0:
        return {"old_shares": int(round(inv)), "new_shares": 1}
    return None


def _parse_bonus_ratio(purpose: str | None) -> dict[str, int] | None:
    """Extract bonus issue ratio (new_shares : existing_shares) from purpose text."""
    if not purpose:
        return None
    m = re.search(r"(\d+)\s*(?:[:]\s*|for\s+)(\d+)", purpose.lower())
    if not m:
        return None
    new_shares = int(m.group(1))
    existing_shares = int(m.group(2))
    if new_shares <= 0 or existing_shares <= 0:
        return None
    return {"new_shares": new_shares, "existing_shares": existing_shares}


def _parse_dividend_amount(purpose: str | None) -> float | None:
    """Extract per-share dividend amount from purpose text."""
    if not purpose:
        return None
    m = re.search(
        r"rs\.?\s*(\d+(?:\.\d+)?)\s*/?\-?\s*(?:per\s*share)?",
        purpose.lower(),
    )
    if m:
        try:
            return float(m.group(1))
        except ValueError:
            return None
    return None


def _parse_face_value(raw: Any) -> float | None:
    """Parse face value safely into a float."""
    if raw is None:
        return None
    s = str(raw).strip()
    if not s or s in ("-", "--", "NA", "N/A", "null", "None"):
        return None
    try:
        return float(s)
    except ValueError:
        m = re.search(r"(\d+(?:\.\d+)?)", s)
        return float(m.group(1)) if m else None


def _compute_adjustment(
    action_type: str,
    split_ratio: dict[str, int] | None,
    bonus_ratio: dict[str, int] | None,
) -> float:
    """Compute multiplicative price adjustment factor (1.0 if not split/bonus)."""
    factor = 1.0
    if split_ratio and split_ratio["old_shares"] > 0:
        factor *= split_ratio["new_shares"] / split_ratio["old_shares"]
    if bonus_ratio and bonus_ratio["existing_shares"] > 0:
        factor *= (bonus_ratio["existing_shares"] + bonus_ratio["new_shares"]) / bonus_ratio[
            "existing_shares"
        ]
    return float(factor)


@task(
    name="scrape-corporate-actions",
    retries=2,
    retry_delay_seconds=30,
)
def scrape_ca_task(
    effective_date: date | None = None,
    start_date: date | None = None,
    end_date: date | None = None,
    chunk_days: int = 180,
    output_base_path: str | None = None,
) -> Path:
    """Scrape NSE corporate actions data for a single date or multi-year range.

    Args:
        effective_date: Single date to scrape (defaults to today when no range given).
        start_date: Inclusive range start date.
        end_date: Inclusive range end date.
        chunk_days: Chunk window in days for multi-year range scrapes.
        output_base_path: Base path for data lake.

    Returns:
        Path to corporate actions reference directory containing JSON files.
    """
    base_dir = (
        Path(output_base_path) if output_base_path else Path(config.storage.data_dir) / "lake"
    )
    ca_dir = base_dir / "reference" / "corporate_actions"
    ca_dir.mkdir(parents=True, exist_ok=True)

    scraper = CorporateActionsScraper()
    try:
        if start_date and end_date:
            logger.info(
                "scraping_corporate_actions_range",
                start_date=start_date.isoformat(),
                end_date=end_date.isoformat(),
                chunk_days=chunk_days,
            )
            raw_dir = ca_dir / "raw"
            scraper.scrape_range(
                start_date=start_date,
                end_date=end_date,
                chunk_days=chunk_days,
                dry_run=False,
                output_dir=raw_dir,
            )
        elif effective_date:
            logger.info("scraping_corporate_actions", effective_date=effective_date)
            from_date = effective_date.strftime("%d-%m-%Y")
            to_date = effective_date.strftime("%d-%m-%Y")
            scraper.scrape(from_date=from_date, to_date=to_date, dry_run=False)
        else:
            logger.info("scraping_corporate_actions", effective_date=date.today())
            scraper.scrape(dry_run=False)
    finally:
        scraper.close()

    return ca_dir


@task(
    name="parse-corporate-actions",
    retries=1,
    retry_delay_seconds=10,
)
def parse_ca_task(
    ca_dir: Path,
    effective_date: date | None = None,
    start_date: date | None = None,
    end_date: date | None = None,
) -> dict[str, Any]:
    """Parse and deduplicate corporate actions JSON payloads within the target date window.

    Args:
        ca_dir: Directory where corporate actions JSON files are stored.
        effective_date: Effective date for single-day runs.
        start_date: Inclusive range start date.
        end_date: Inclusive range end date.

    Returns:
        Dictionary with parsed deduplicated events and range metadata.
    """
    eff_date = effective_date or date.today()
    range_start = start_date or eff_date
    range_end = end_date or eff_date
    logger.info(
        "parsing_corporate_actions",
        start_date=range_start.isoformat(),
        end_date=range_end.isoformat(),
    )

    events: list[dict[str, Any]] = []
    seen: set[tuple[str, str, str, str, str]] = set()

    json_candidates = list(ca_dir.glob("*.json"))
    raw_subdir = ca_dir / "raw"
    if raw_subdir.exists():
        json_candidates.extend(raw_subdir.glob("*.json"))
    json_files = sorted(set(json_candidates))

    for jf in json_files:
        try:
            with open(jf, encoding="utf-8") as f:
                data = json.load(f)
        except Exception as e:
            logger.warning("failed_to_load_json", path=str(jf), error=str(e))
            continue

        if not isinstance(data, list):
            if isinstance(data, dict):
                for key in ("data", "corporates", "result", "items"):
                    if key in data and isinstance(data[key], list):
                        data = data[key]
                        break
        if not isinstance(data, list):
            continue

        for item in data:
            if not isinstance(item, dict):
                continue
            ex = item.get("exDate") or item.get("EX-DATE") or item.get("ex_date")
            parsed_ex = _parse_ca_date(ex)
            if parsed_ex is None:
                continue
            if not (range_start <= parsed_ex <= range_end):
                continue

            symbol = str(item.get("symbol") or item.get("SYMBOL") or "").strip()
            if not symbol:
                continue

            series = str(item.get("series") or item.get("SERIES") or "").strip()
            subject = str(
                item.get("subject") or item.get("PURPOSE") or item.get("purpose") or ""
            ).strip()
            isin = str(item.get("isin") or item.get("ISIN") or "").strip()
            dedup_key = (symbol, parsed_ex.isoformat(), series, subject, isin)
            if dedup_key in seen:
                continue
            seen.add(dedup_key)

            ev = {
                "SYMBOL": symbol,
                "COMPANY": item.get("comp") or item.get("company") or item.get("COMPANY"),
                "SERIES": series or None,
                "FACE VALUE": item.get("faceVal")
                or item.get("FACE VALUE")
                or item.get("face_value"),
                "PURPOSE": subject or None,
                "EX-DATE": parsed_ex.isoformat(),
                "RECORD DATE": item.get("recDate")
                or item.get("RECORD DATE")
                or item.get("record_date"),
                "BC START DATE": item.get("bcStartDate")
                or item.get("BC START DATE")
                or item.get("bc_start_date"),
                "BC END DATE": item.get("bcEndDate")
                or item.get("BC END DATE")
                or item.get("bc_end_date"),
                "ND START DATE": item.get("ndStartDate")
                or item.get("ND START DATE")
                or item.get("nd_start_date"),
                "ND END DATE": item.get("ndEndDate")
                or item.get("ND END DATE")
                or item.get("nd_end_date"),
                "ACTUAL PAYMENT DATE": (
                    item.get("caBroadcastDate")
                    or item.get("ACTUAL PAYMENT DATE")
                    or item.get("actual_payment_date")
                ),
                "ISIN": isin or None,
            }
            events.append(ev)

    result = {
        "events": events,
        "count": len(events),
        "effective_date": eff_date.isoformat(),
        "start_date": range_start.isoformat(),
        "end_date": range_end.isoformat(),
        "status": "ok",
    }
    logger.info(
        "parsed_corporate_actions",
        count=result["count"],
        start_date=result["start_date"],
        end_date=result["end_date"],
    )
    return result


@task(
    name="write-corporate-actions-parquet",
    retries=1,
    retry_delay_seconds=10,
)
def write_ca_parquet_task(parse_result: dict[str, Any], output_base_path: str | None = None) -> str:
    """Validate and write parsed corporate actions to year-partitioned Parquet files.

    Args:
        parse_result: Output from parse_ca_task.
        output_base_path: Base path for data lake.

    Returns:
        Path to written Parquet file (single-year run) or corporate_actions root directory.
    """
    events = parse_result.get("events") or []
    if not events:
        logger.warning("no_corporate_actions_to_write")
        return ""

    raw_base = (
        Path(output_base_path) if output_base_path else Path(config.storage.data_dir) / "lake"
    )
    output_base = raw_base if raw_base.name == "lake" else raw_base / "lake"
    output_dir = output_base / "reference" / "corporate_actions"
    output_dir.mkdir(parents=True, exist_ok=True)

    normalized: list[dict[str, Any]] = []
    seen_ca_ids: set[str] = set()
    ingest_ms = int(time.time() * 1000)
    today = date.today()

    for ev in events:
        symbol_raw = ev.get("SYMBOL") or ev.get("symbol")
        symbol = str(symbol_raw).strip() if symbol_raw else ""
        if not symbol:
            continue

        ex_dt = _parse_ca_date(ev.get("EX-DATE") or ev.get("ex_date"))
        if ex_dt is None:
            continue
        ex_iso = ex_dt.isoformat()

        company = ev.get("COMPANY") or ev.get("company") or ev.get("company_name")
        series = ev.get("SERIES") or ev.get("series")
        face_value = _parse_face_value(
            ev.get("FACE VALUE") or ev.get("face_value") or ev.get("faceVal")
        )
        purpose_raw = ev.get("PURPOSE") or ev.get("purpose") or ev.get("subject")
        purpose = str(purpose_raw).strip() if purpose_raw else None

        rec_dt = _parse_ca_date(ev.get("RECORD DATE") or ev.get("record_date") or ev.get("recDate"))
        bc_start_dt = _parse_ca_date(ev.get("BC START DATE") or ev.get("bc_start_date"))
        bc_end_dt = _parse_ca_date(ev.get("BC END DATE") or ev.get("bc_end_date"))
        nd_start_dt = _parse_ca_date(ev.get("ND START DATE") or ev.get("nd_start_date"))
        nd_end_dt = _parse_ca_date(ev.get("ND END DATE") or ev.get("nd_end_date"))
        pay_dt = _parse_ca_date(
            ev.get("ACTUAL PAYMENT DATE")
            or ev.get("actual_payment_date")
            or ev.get("caBroadcastDate")
        )
        isin_raw = ev.get("ISIN") or ev.get("isin")
        isin = str(isin_raw).strip() if isin_raw else None

        action_type = ev.get("action_type") or _parse_action_type(purpose)
        p_lower = (purpose or "").lower()
        split_ratio = (
            _parse_split_ratio(purpose)
            if (
                action_type == "SPLIT"
                or any(re.search(pat, p_lower) for pat in _ACTION_TYPE_PATTERNS["SPLIT"])
            )
            else None
        )
        bonus_ratio = (
            _parse_bonus_ratio(purpose)
            if (
                action_type == "BONUS"
                or any(re.search(pat, p_lower) for pat in _ACTION_TYPE_PATTERNS["BONUS"])
            )
            else None
        )
        dividend_amount = _parse_dividend_amount(purpose) if action_type == "DIVIDEND" else None
        adjustment_factor = (
            float(ev["adjustment_factor"])
            if ev.get("adjustment_factor") is not None
            else _compute_adjustment(action_type, split_ratio, bonus_ratio)
        )

        ca_key = f"{symbol}|{ex_iso}|{series or ''}|{purpose or ''}|{isin or ''}"
        ca_id = ev.get("ca_id") or hashlib.sha256(ca_key.encode("utf-8")).hexdigest()[:24]
        if ca_id in seen_ca_ids:
            continue
        seen_ca_ids.add(ca_id)

        bc_start_iso = bc_start_dt.isoformat() if bc_start_dt else None
        bc_end_iso = bc_end_dt.isoformat() if bc_end_dt else None

        row = {
            "event_id": ev.get("event_id") or ca_id,
            "ca_id": ca_id,
            "event_time": ev.get("event_time") or ingest_ms,
            "ingest_time": ev.get("ingest_time") or ingest_ms,
            "source": ev.get("source") or "nse_corporate_actions",
            "schema_version": ev.get("schema_version") or "v1",
            "entity_id": f"{symbol}:NSE",
            "exchange": "NSE",
            "symbol": symbol,
            "company": str(company).strip() if company else None,
            "company_name": str(company).strip() if company else None,
            "series": str(series).strip() if series else None,
            "face_value": face_value,
            "purpose": purpose,
            "raw_purpose": purpose,
            "ex_date": ex_iso,
            "record_date": rec_dt.isoformat() if rec_dt else None,
            "bc_start_date": bc_start_iso,
            "bc_end_date": bc_end_iso,
            "book_closure_start": bc_start_iso,
            "book_closure_end": bc_end_iso,
            "nd_start_date": nd_start_dt.isoformat() if nd_start_dt else None,
            "nd_end_date": nd_end_dt.isoformat() if nd_end_dt else None,
            "actual_payment_date": pay_dt.isoformat() if pay_dt else None,
            "isin": isin,
            "action_type": action_type,
            "adjustment_factor": adjustment_factor,
            # Scalar columns hold split/bonus integers for ClickHouse; struct columns kept null
            # so Polars to_dicts() does not emit all-null nested structs during Draft7 validation.
            "split_ratio": None,
            "bonus_ratio": None,
            "split_old_shares": split_ratio["old_shares"] if split_ratio else None,
            "split_new_shares": split_ratio["new_shares"] if split_ratio else None,
            "bonus_new_shares": bonus_ratio["new_shares"] if bonus_ratio else None,
            "bonus_existing": bonus_ratio["existing_shares"] if bonus_ratio else None,
            "dividend_amount": dividend_amount,
            "status": "EFFECTIVE" if ex_dt <= today else "ANNOUNCED",
            "year": ex_dt.year,
            "month": ex_dt.month,
            "day": ex_dt.day,
        }
        normalized.append(row)

    if not normalized:
        logger.warning("no_valid_corporate_actions_after_normalization")
        return ""

    schema = {
        "event_id": pl.Utf8,
        "ca_id": pl.Utf8,
        "event_time": pl.Int64,
        "ingest_time": pl.Int64,
        "source": pl.Utf8,
        "schema_version": pl.Utf8,
        "entity_id": pl.Utf8,
        "exchange": pl.Utf8,
        "symbol": pl.Utf8,
        "company": pl.Utf8,
        "company_name": pl.Utf8,
        "series": pl.Utf8,
        "face_value": pl.Float64,
        "purpose": pl.Utf8,
        "raw_purpose": pl.Utf8,
        "ex_date": pl.Utf8,
        "record_date": pl.Utf8,
        "bc_start_date": pl.Utf8,
        "bc_end_date": pl.Utf8,
        "book_closure_start": pl.Utf8,
        "book_closure_end": pl.Utf8,
        "nd_start_date": pl.Utf8,
        "nd_end_date": pl.Utf8,
        "actual_payment_date": pl.Utf8,
        "isin": pl.Utf8,
        "action_type": pl.Utf8,
        "adjustment_factor": pl.Float64,
        "split_ratio": pl.Null,
        "bonus_ratio": pl.Null,
        "split_old_shares": pl.Int64,
        "split_new_shares": pl.Int64,
        "bonus_new_shares": pl.Int64,
        "bonus_existing": pl.Int64,
        "dividend_amount": pl.Float64,
        "status": pl.Utf8,
        "year": pl.Int64,
        "month": pl.Int64,
        "day": pl.Int64,
    }
    df = pl.DataFrame(normalized, schema=schema)

    written_files: list[Path] = []
    years = sorted(df["year"].unique().to_list())
    for yr in years:
        year_df = df.filter(pl.col("year") == yr)
        partition_dir = write_df_safe(
            df=year_df,
            dataset=f"reference/corporate_actions/year={yr}",
            base_path=output_base,
            schema_name="corporate_actions",
            schema_dir="schemas/parquet",
            compression="snappy",
            fail_on_validation_errors=True,
            quarantine_dir=output_base / "quarantine",
        )
        out_file = partition_dir / "data.parquet"
        written_files.append(out_file)
        logger.info("wrote_corporate_actions_year", year=yr, path=str(out_file), count=len(year_df))

    return str(written_files[0]) if len(written_files) == 1 else str(output_dir)


@task(
    name="load-corporate-actions-clickhouse",
    retries=2,
    retry_delay_seconds=15,
)
def load_ca_clickhouse_task(parquet_path: str) -> dict[str, Any]:
    """Load validated corporate actions Parquet files into ClickHouse."""
    from champion.warehouse.clickhouse.batch_loader import ClickHouseLoader

    loader = ClickHouseLoader()
    loader.connect()
    try:
        stats = loader.load_parquet_files(table="corporate_actions", source_path=parquet_path)
    finally:
        loader.disconnect()
    logger.info("loaded_corporate_actions_clickhouse", **stats)
    return stats


@flow(name="corporate-actions-etl", log_prints=True)
def corporate_actions_etl_flow(
    effective_date: date | None = None,
    output_base_path: str | None = None,
    load_to_clickhouse: bool = False,
    start_date: date | None = None,
    end_date: date | None = None,
    chunk_days: int = 180,
) -> dict[str, Any]:
    """ETL flow for NSE corporate actions data.

    Args:
        effective_date: Single date to process (defaults to today when no range provided).
        output_base_path: Base path for data lake.
        load_to_clickhouse: Whether to load Parquet output into ClickHouse.
        start_date: Optional inclusive range start date.
        end_date: Optional inclusive range end date.
        chunk_days: Chunk size in days when scraping a multi-year range.

    Returns:
        Dictionary with pipeline statistics.
    """
    if (start_date and not end_date) or (end_date and not start_date):
        raise ValueError("Both start_date and end_date must be provided together")
    if start_date and end_date and start_date > end_date:
        raise ValueError(f"start_date ({start_date}) must be <= end_date ({end_date})")

    eff_date = effective_date or end_date or date.today()
    range_start = start_date or eff_date
    range_end = end_date or eff_date

    logger.info(
        "starting_corporate_actions_etl_flow",
        effective_date=eff_date,
        start_date=range_start,
        end_date=range_end,
        load_to_clickhouse=load_to_clickhouse,
    )

    mlflow.set_experiment("corporate-actions-etl")
    run_label = f"ca-etl-{range_start}-to-{range_end}" if start_date else f"ca-etl-{eff_date}"
    with mlflow.start_run(run_name=run_label):
        mlflow.log_param("effective_date", str(eff_date))
        mlflow.log_param("start_date", str(range_start))
        mlflow.log_param("end_date", str(range_end))
        mlflow.log_param("load_to_clickhouse", load_to_clickhouse)

        try:
            ca_dir = scrape_ca_task(
                effective_date=effective_date,
                start_date=start_date,
                end_date=end_date,
                chunk_days=chunk_days,
                output_base_path=output_base_path,
            )
            mlflow.log_param("ca_directory", str(ca_dir))

            parse_result = parse_ca_task(
                ca_dir=ca_dir,
                effective_date=effective_date,
                start_date=start_date,
                end_date=end_date,
            )
            mlflow.log_metric("events_parsed", parse_result["count"])

            parquet_path = write_ca_parquet_task(parse_result, output_base_path)
            mlflow.log_param("parquet_path", parquet_path)

            clickhouse_rows = 0
            if load_to_clickhouse and parquet_path:
                stats = load_ca_clickhouse_task(parquet_path)
                clickhouse_rows = int(stats.get("total_rows", 0))
                mlflow.log_metric("clickhouse_rows", clickhouse_rows)

            result = {
                "status": "completed",
                "effective_date": str(eff_date),
                "start_date": str(range_start),
                "end_date": str(range_end),
                "events_processed": parse_result["count"],
                "parquet_path": parquet_path,
                "clickhouse_rows": clickhouse_rows,
                "note": parse_result.get("status", ""),
            }

            logger.info("corporate_actions_etl_flow_complete", **result)
            return result

        except Exception as e:
            logger.error("corporate_actions_etl_flow_failed", error=str(e))
            mlflow.log_param("error", str(e))
            raise
