"""Central registry and Prefect deployment wiring for all Champion ingestion flows."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import structlog

from champion.orchestration.flows.bulk_block_deals_flow import (
    bulk_block_deals_date_range_etl_flow,
    bulk_block_deals_etl_flow,
)
from champion.orchestration.flows.combined_flows import (
    bse_only_etl_flow,
    combined_equity_etl_flow,
)
from champion.orchestration.flows.corporate_actions_flow import corporate_actions_etl_flow
from champion.orchestration.flows.financeindia_flow import financeindia_silver_flow
from champion.orchestration.flows.flows import (
    bhavcopy_backfill_flow,
    index_constituent_etl_flow,
    nse_bhavcopy_etl_flow,
    nse_option_chain_flow,
)
from champion.orchestration.flows.macro_flow import macro_indicators_flow
from champion.orchestration.flows.mca_financials_flow import mca_financials_etl_flow
from champion.orchestration.flows.normalization_job import raw_to_normalized_flow
from champion.orchestration.flows.quarterly_financial_flow import quarterly_financials_etl_flow
from champion.orchestration.flows.research_data_flow import (
    factors_flow,
    features_indicators_flow,
    index_constituents_archive_flow,
    instrument_profile_flow,
)
from champion.orchestration.flows.shareholding_flow import (
    bse_shareholding_etl_flow,
    nse_shareholding_etl_flow,
)
from champion.orchestration.flows.symbol_master_flow import symbol_master_etl_flow
from champion.orchestration.flows.trading_calendar_flow import trading_calendar_etl_flow

logger = structlog.get_logger()


@dataclass(frozen=True)
class IngestionFlowSpec:
    """Metadata and default deployment configuration for an ingestion Prefect flow."""

    key: str
    flow: Any
    deployment_name: str
    description: str
    cron: str | None = None
    timezone: str = "Asia/Kolkata"
    parameters: dict[str, Any] | None = None
    tags: tuple[str, ...] = ("ingestion",)


INGESTION_FLOWS: tuple[IngestionFlowSpec, ...] = (
    IngestionFlowSpec(
        key="nse-bhavcopy",
        flow=nse_bhavcopy_etl_flow,
        deployment_name="nse-bhavcopy-daily",
        description="Daily NSE CM bhavcopy OHLC ingestion",
        cron="0 18 * * 1-5",
        parameters={"load_to_clickhouse": True, "output_base_path": "data/lake"},
        tags=("ingestion", "nse", "ohlc", "daily"),
    ),
    IngestionFlowSpec(
        key="bhavcopy-backfill",
        flow=bhavcopy_backfill_flow,
        deployment_name="bhavcopy-backfill-manual",
        description="Date-range backfill for NSE bhavcopy OHLC",
        tags=("ingestion", "nse", "ohlc", "backfill"),
    ),
    IngestionFlowSpec(
        key="combined-equity",
        flow=combined_equity_etl_flow,
        deployment_name="combined-equity-daily",
        description="Combined NSE + BSE equity OHLC ingestion with ISIN deduplication",
        cron="15 18 * * 1-5",
        parameters={"load_to_clickhouse": True, "enable_bse": True},
        tags=("ingestion", "nse", "bse", "ohlc", "daily"),
    ),
    IngestionFlowSpec(
        key="bse-only",
        flow=bse_only_etl_flow,
        deployment_name="bse-only-daily",
        description="BSE equity bhavcopy ingestion",
        tags=("ingestion", "bse", "ohlc"),
    ),
    IngestionFlowSpec(
        key="raw-to-normalized",
        flow=raw_to_normalized_flow,
        deployment_name="raw-to-normalized-ohlc",
        description="Normalize raw ClickHouse equity OHLC rows into normalized Parquet/ClickHouse",
        tags=("ingestion", "normalization", "ohlc"),
    ),
    IngestionFlowSpec(
        key="symbol-master",
        flow=symbol_master_etl_flow,
        deployment_name="symbol-master-daily",
        description="NSE EQUITY_L symbol master ingestion",
        cron="30 8 * * 1-5",
        parameters={"load_to_clickhouse": True},
        tags=("ingestion", "nse", "reference", "symbol-master"),
    ),
    IngestionFlowSpec(
        key="index-constituents",
        flow=index_constituent_etl_flow,
        deployment_name="index-constituents-weekly",
        description="NSE index constituent weights and membership ingestion",
        cron="0 19 * * 5",
        parameters={"load_to_clickhouse": True},
        tags=("ingestion", "nse", "reference", "indices"),
    ),
    IngestionFlowSpec(
        key="corporate-actions",
        flow=corporate_actions_etl_flow,
        deployment_name="corporate-actions-daily",
        description="NSE corporate actions ingestion",
        cron="30 18 * * 1-5",
        parameters={"load_to_clickhouse": True},
        tags=("ingestion", "nse", "reference", "corporate-actions"),
    ),
    IngestionFlowSpec(
        key="bulk-block-deals",
        flow=bulk_block_deals_etl_flow,
        deployment_name="bulk-block-deals-daily",
        description="NSE bulk and block deals ingestion",
        cron="45 18 * * 1-5",
        parameters={"deal_type": "both", "load_to_clickhouse": True},
        tags=("ingestion", "nse", "deals", "daily"),
    ),
    IngestionFlowSpec(
        key="bulk-block-deals-range",
        flow=bulk_block_deals_date_range_etl_flow,
        deployment_name="bulk-block-deals-backfill",
        description="NSE bulk and block deals date-range backfill ingestion",
        tags=("ingestion", "nse", "deals", "backfill"),
    ),
    IngestionFlowSpec(
        key="trading-calendar",
        flow=trading_calendar_etl_flow,
        deployment_name="trading-calendar-monthly",
        description="NSE trading calendar holiday and trading-day ingestion",
        cron="0 7 1 * *",
        parameters={"load_to_clickhouse": True},
        tags=("ingestion", "nse", "reference", "calendar"),
    ),
    IngestionFlowSpec(
        key="macro-indicators",
        flow=macro_indicators_flow,
        deployment_name="macro-indicators-weekly",
        description="RBI and MoSPI macro indicator ingestion",
        tags=("ingestion", "macro", "rbi", "mospi"),
    ),
    IngestionFlowSpec(
        key="option-chain",
        flow=nse_option_chain_flow,
        deployment_name="option-chain-intraday",
        description="NSE option chain snapshot ingestion",
        parameters={"symbols": ["NIFTY", "BANKNIFTY"], "output_dir": "data/option_chain"},
        tags=("ingestion", "nse", "derivatives", "option-chain"),
    ),
    IngestionFlowSpec(
        key="quarterly-financials",
        flow=quarterly_financials_etl_flow,
        deployment_name="quarterly-financials-daily",
        description="NSE quarterly financial filings (XBRL & results-data) ingestion",
        cron="0 20 * * 1-5",
        parameters={"load_to_clickhouse": True},
        tags=("ingestion", "nse", "fundamentals", "quarterly-financials"),
    ),
    IngestionFlowSpec(
        key="mca-financials",
        flow=mca_financials_etl_flow,
        deployment_name="mca-financials-manual",
        description="MCA/BSE financial statements ingestion",
        tags=("ingestion", "bse", "mca", "fundamentals"),
    ),
    IngestionFlowSpec(
        key="bse-shareholding",
        flow=bse_shareholding_etl_flow,
        deployment_name="bse-shareholding-quarterly",
        description="BSE quarterly shareholding pattern ingestion",
        tags=("ingestion", "bse", "fundamentals", "shareholding"),
    ),
    IngestionFlowSpec(
        key="nse-shareholding",
        flow=nse_shareholding_etl_flow,
        deployment_name="nse-shareholding-quarterly",
        description="NSE corporate shareholding pattern ingestion (master + XBRL)",
        cron="0 20 * * 1-5",
        parameters={"load_to_clickhouse": True},
        tags=("ingestion", "nse", "fundamentals", "shareholding"),
    ),
    IngestionFlowSpec(
        key="financeindia-silver",
        flow=financeindia_silver_flow,
        deployment_name="financeindia-silver-daily",
        description="financeindia delivery %, index valuation, surveillance, FII/DII and sector profiles",
        cron="30 19 * * 1-5",
        tags=("ingestion", "nse", "financeindia", "daily"),
    ),
    IngestionFlowSpec(
        key="index-membership-archive",
        flow=index_constituents_archive_flow,
        deployment_name="index-membership-weekly",
        description="NSE index membership snapshots from archive files",
        cron="0 19 * * 6",
        tags=("research", "nse", "indices"),
    ),
    IngestionFlowSpec(
        key="instrument-profile",
        flow=instrument_profile_flow,
        deployment_name="instrument-profile-daily",
        description="One clean identity and sector row per symbol",
        cron="45 19 * * 1-5",
        tags=("research", "reference"),
    ),
    IngestionFlowSpec(
        key="features-indicators",
        flow=features_indicators_flow,
        deployment_name="features-indicators-daily",
        description="Split-adjusted technical indicators (incremental)",
        cron="0 21 * * 1-5",
        tags=("research", "features", "daily"),
    ),
    IngestionFlowSpec(
        key="factor-snapshot",
        flow=factors_flow,
        deployment_name="factor-snapshot-daily",
        description="Point-in-time quality/value/momentum factor snapshot (skips an existing date)",
        cron="30 21 * * 1-5",
        tags=("research", "factors", "daily"),
    ),
)


def list_ingestion_flows() -> list[dict[str, Any]]:
    """Return metadata for all wired Prefect ingestion flows."""
    return [
        {
            "key": spec.key,
            "flow_name": getattr(spec.flow, "name", spec.key),
            "deployment_name": spec.deployment_name,
            "cron": spec.cron,
            "description": spec.description,
            "tags": list(spec.tags),
        }
        for spec in INGESTION_FLOWS
    ]


def deploy_all_ingestion_flows(
    work_queue_name: str = "default",
    apply: bool = True,
) -> list[dict[str, Any]]:
    """Build and optionally apply Prefect deployments for all ingestion flows.

    Args:
        work_queue_name: Prefect work queue name.
        apply: Whether to register the deployments with the Prefect API server.

    Returns:
        List of deployment summary dicts.
    """
    from prefect.client.schemas.schedules import CronSchedule
    from prefect.deployments import Deployment

    results: list[dict[str, Any]] = []
    for spec in INGESTION_FLOWS:
        schedules = [CronSchedule(cron=spec.cron, timezone=spec.timezone)] if spec.cron else None
        deployment = Deployment.build_from_flow(
            flow=spec.flow,
            name=spec.deployment_name,
            description=spec.description,
            schedules=schedules,
            parameters=spec.parameters or {},
            work_queue_name=work_queue_name,
            tags=list(spec.tags),
            skip_upload=True,
            apply=apply,
        )
        results.append(
            {
                "key": spec.key,
                "flow_name": getattr(spec.flow, "name", spec.key),
                "deployment_name": spec.deployment_name,
                "applied": apply,
                "schedule": spec.cron,
                "deployment_id": str(getattr(deployment, "id", "")) if apply else None,
            }
        )
        logger.info(
            "prefect_deployment_built",
            flow_name=getattr(spec.flow, "name", spec.key),
            deployment_name=spec.deployment_name,
            applied=apply,
        )
    return results
