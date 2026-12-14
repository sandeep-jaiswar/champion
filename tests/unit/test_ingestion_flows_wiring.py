"""Tests verifying Prefect @flow wiring across all ingestion pipelines."""

from __future__ import annotations

from datetime import date
from pathlib import Path
from unittest.mock import Mock, patch

import pandas as pd
import polars as pl
from champion.cli import app
from champion.orchestration import (
    INGESTION_FLOWS,
    deploy_all_ingestion_flows,
    list_ingestion_flows,
)
from champion.orchestration.flows.corporate_actions_flow import corporate_actions_etl_flow
from champion.orchestration.flows.flows import bhavcopy_backfill_flow, nse_option_chain_flow
from champion.orchestration.flows.mca_financials_flow import mca_financials_etl_flow
from champion.orchestration.flows.quarterly_financial_flow import quarterly_financials_etl_flow
from champion.orchestration.flows.shareholding_flow import (
    bse_shareholding_etl_flow,
    nse_shareholding_etl_flow,
)
from champion.orchestration.flows.symbol_master_flow import symbol_master_etl_flow
from champion.scrapers.nse.nse_shareholding import parse_shareholding_xbrl_bytes
from prefect.flows import Flow
from typer.testing import CliRunner

runner = CliRunner()


def test_all_ingestion_flows_are_prefect_flows():
    """Every registered ingestion pipeline must be decorated as a Prefect @flow."""
    assert len(INGESTION_FLOWS) >= 16
    names = set()
    for spec in INGESTION_FLOWS:
        assert isinstance(spec.flow, Flow), f"{spec.key} is not a Prefect Flow"
        assert spec.flow.name not in names
        names.add(spec.flow.name)

    expected = {
        "nse-bhavcopy-etl",
        "bhavcopy-backfill-etl",
        "combined-equity-etl",
        "bse-only-etl",
        "raw-to-normalized",
        "symbol-master-etl",
        "index-constituent-etl",
        "corporate-actions-etl",
        "bulk-block-deals-etl",
        "bulk-block-deals-date-range-etl",
        "trading-calendar-etl",
        "macro-indicators-etl",
        "nse-option-chain-scrape-flow",
        "quarterly-financials-etl",
        "mca-financials-etl",
        "bse-shareholding-etl",
        "nse-shareholding-etl",
    }
    assert expected.issubset(names)


def test_list_and_dry_build_deployments():
    """Verify deployment metadata list and dry-run build succeed."""
    items = list_ingestion_flows()
    assert len(items) == len(INGESTION_FLOWS)

    built = deploy_all_ingestion_flows(apply=False)
    assert len(built) == len(INGESTION_FLOWS)
    assert all(entry["applied"] is False for entry in built)


def test_nse_option_chain_flow_runs_with_mocked_scraper(tmp_path: Path):
    """Verify nse_option_chain_flow resolves option_chain_tasks and executes."""
    sample_df = pl.DataFrame(
        {
            "symbol": ["NIFTY"],
            "strike_price": [24000.0],
            "option_type": ["CE"],
        }
    )
    with patch("champion.orchestration.tasks.option_chain_tasks.OptionChainScraper") as mock_cls:
        scraper = Mock()
        scraper.scrape.return_value = sample_df
        mock_cls.return_value = scraper

        result = nse_option_chain_flow(
            symbols=["NIFTY"],
            output_dir=str(tmp_path / "option_chain"),
            save_raw_json=False,
        )

    assert result["total_symbols"] == 1
    assert result["successful"] == 1
    assert result["total_rows"] == 1
    scraper.close.assert_called_once()


def test_symbol_master_etl_flow_writes_parquet(tmp_path: Path, monkeypatch):
    """Verify symbol_master_etl_flow parses EQUITY_L.csv and writes Parquet."""
    data_dir = tmp_path / "data"
    data_dir.mkdir(parents=True, exist_ok=True)
    csv_path = data_dir / "EQUITY_L.csv"
    csv_path.write_text(
        "SYMBOL,NAME OF COMPANY,SERIES,DATE OF LISTING,PAID UP VALUE,MARKET LOT,ISIN NUMBER,FACE VALUE\n"
        "TCS,Tata Consultancy Services Limited,EQ,25-AUG-2004,1,1,INE467B01029,1\n",
        encoding="utf-8",
    )

    monkeypatch.setattr(
        "champion.orchestration.flows.symbol_master_flow.config.storage.data_dir", data_dir
    )

    with patch("champion.orchestration.flows.symbol_master_flow.SymbolMasterScraper") as mock_cls:
        mock_cls.return_value = Mock()
        result = symbol_master_etl_flow(
            output_base_path=str(tmp_path / "lake"),
            load_to_clickhouse=False,
            effective_date=date(2025, 1, 15),
        )

    assert result["status"] == "success"
    assert result["rows_parsed"] == 1
    assert Path(result["parquet_file"]).exists()


def test_quarterly_financials_etl_flow_writes_parquet(tmp_path: Path):
    """Verify quarterly_financials_etl_flow executes end-to-end with mocked scraper."""
    norm_df = pd.DataFrame(
        [
            {
                "symbol": "TCS",
                "company_name": "Tata Consultancy Services Limited",
                "statement_type": "CONSOLIDATED",
                "period_end_date": date(2024, 12, 31),
                "filing_date": date(2025, 1, 9),
                "xbrl_url": None,
                "params": None,
                "seq_number": None,
            }
        ]
    )

    with patch(
        "champion.orchestration.flows.quarterly_financial_flow.QuarterlyResultsScraper"
    ) as mock_cls:
        scraper = Mock()
        scraper.get_master.return_value = norm_df
        scraper.normalize_master_dataframe.return_value = norm_df
        scraper.download_documents_mapped.return_value = ([], {})
        scraper._new_client.return_value.__enter__ = Mock(return_value=Mock())
        scraper._new_client.return_value.__exit__ = Mock(return_value=False)
        mock_cls.return_value = scraper

        result = quarterly_financials_etl_flow(
            start_date=date(2025, 1, 1),
            end_date=date(2025, 1, 10),
            symbol="TCS",
            output_base_path=str(tmp_path / "lake"),
            load_to_clickhouse=False,
        )

    assert result["status"] == "success"
    assert result["records_found"] == 1
    assert result["records_parsed"] == 1
    assert Path(result["parquet_file"]).exists()


def test_bse_shareholding_etl_flow_writes_parquet(tmp_path: Path):
    """Verify bse_shareholding_etl_flow scrapes, parses, and writes Parquet."""
    html_file = tmp_path / "shp.html"
    html_file.write_text(
        "<html><body><table><tr><td>Promoter</td><td>50.3%</td></tr></table></body></html>",
        encoding="utf-8",
    )

    with patch("champion.orchestration.flows.shareholding_flow.BseShareholdingScraper") as mock_cls:
        scraper = Mock()
        scraper.scrape_multiple.return_value = [html_file]
        mock_cls.return_value = scraper

        result = bse_shareholding_etl_flow(
            scrip_codes=["500325"],
            symbols=["RELIANCE"],
            quarter_end_date=date(2024, 12, 31),
            output_base_path=str(tmp_path / "lake"),
            load_to_clickhouse=False,
        )

    assert result["status"] == "success"
    assert result["files_scraped"] == 1
    assert result["rows_parsed"] == 1
    assert Path(result["parquet_file"]).exists()


def test_nse_shareholding_etl_flow_and_xbrl_parser(tmp_path: Path):
    """Verify nse_shareholding_etl_flow normalizes NSE master data and parses XBRL."""
    xbrl_xml = b"""<?xml version="1.0" encoding="UTF-8"?>
<xbrli:xbrl xmlns:xbrli="http://www.xbrl.org/2003/instance"
            xmlns:in-bse-shp="http://www.bseindia.com/xbrl/shp/2022-03-31/in-bse-shp">
  <in-bse-shp:NumberOfShares contextRef="ShareholdingOfPromoterAndPromoterGroup_ContextI">5000</in-bse-shp:NumberOfShares>
  <in-bse-shp:ShareholdingAsAPercentageOfTotalNumberOfShares contextRef="ShareholdingOfPromoterAndPromoterGroup_ContextI">0.50</in-bse-shp:ShareholdingAsAPercentageOfTotalNumberOfShares>
  <in-bse-shp:NumberOfShares contextRef="InstitutionsDomestic_ContextI">2000</in-bse-shp:NumberOfShares>
  <in-bse-shp:ShareholdingAsAPercentageOfTotalNumberOfShares contextRef="InstitutionsDomestic_ContextI">0.20</in-bse-shp:ShareholdingAsAPercentageOfTotalNumberOfShares>
  <in-bse-shp:NumberOfShares contextRef="InstitutionsForeign_ContextI">1500</in-bse-shp:NumberOfShares>
  <in-bse-shp:ShareholdingAsAPercentageOfTotalNumberOfShares contextRef="InstitutionsForeign_ContextI">0.15</in-bse-shp:ShareholdingAsAPercentageOfTotalNumberOfShares>
  <in-bse-shp:NumberOfShares contextRef="ShareholdingPattern_ContextI">10000</in-bse-shp:NumberOfShares>
</xbrli:xbrl>"""
    parsed_xbrl = parse_shareholding_xbrl_bytes(xbrl_xml)
    assert parsed_xbrl["promoter_shares"] == 5000
    assert parsed_xbrl["promoter_shareholding_percent"] == 50.0
    assert parsed_xbrl["dii_shares"] == 2000
    assert parsed_xbrl["fii_shares"] == 1500
    assert parsed_xbrl["institutional_shares"] == 3500
    assert parsed_xbrl["total_shares_outstanding"] == 10000

    raw_df = pd.DataFrame(
        [
            {
                "symbol": "RELIANCE",
                "name": "Reliance Industries Limited",
                "date": "30-SEP-2026",
                "submissionDate": "21-OCT-2026",
                "pr_and_prgrp": "50.44",
                "public_val": "49.56",
                "employeeTrusts": "0",
                "isin": "INE002A01018",
                "recordId": "216074",
                "xbrl": "",
            }
        ]
    )
    with patch(
        "champion.scrapers.nse.nse_shareholding.NseShareholdingScraper.scrape", return_value=raw_df
    ):
        result = nse_shareholding_etl_flow(
            start_date=date(2026, 7, 1),
            end_date=date(2026, 12, 7),
            output_base_path=str(tmp_path / "lake"),
            load_to_clickhouse=False,
        )

    assert result["status"] == "success"
    assert result["normalized_records"] == 1
    assert len(result["parquet_files"]) == 1
    assert Path(result["parquet_files"][0]).exists()


def test_mca_financials_etl_flow_writes_parquet(tmp_path: Path):
    """Verify mca_financials_etl_flow scrapes, parses, and writes Parquet."""
    html_file = tmp_path / "fin.html"
    html_file.write_text("<html><body><table></table></body></html>", encoding="utf-8")

    with patch("champion.orchestration.flows.mca_financials_flow.McaFinancialsScraper") as mock_cls:
        scraper = Mock()
        scraper.scrape_multiple.return_value = [html_file]
        mock_cls.return_value = scraper

        result = mca_financials_etl_flow(
            scrip_codes=["500325"],
            symbols=["RELIANCE"],
            from_date=date(2024, 10, 1),
            to_date=date(2024, 12, 31),
            output_base_path=str(tmp_path / "lake"),
            load_to_clickhouse=False,
        )

    assert result["status"] == "success"
    assert result["files_scraped"] == 1
    assert result["rows_parsed"] == 1
    assert Path(result["parquet_file"]).exists()


def test_bhavcopy_backfill_flow_skips_weekends(tmp_path: Path):
    """Verify bhavcopy_backfill_flow skips Sat/Sun and runs weekday flows."""
    # 2025-01-10 (Fri) -> 2025-01-13 (Mon)
    with patch("champion.orchestration.flows.flows.nse_bhavcopy_etl_flow") as mock_flow:
        mock_flow.return_value = {"rows_processed": 100}
        result = bhavcopy_backfill_flow(
            start_date=date(2025, 1, 10),
            end_date=date(2025, 1, 13),
            output_base_path=str(tmp_path / "lake"),
            load_to_clickhouse=False,
            dry_run=False,
        )

    assert result["processed_dates"] == ["2025-01-10", "2025-01-13"]
    assert result["skipped_weekends"] == ["2025-01-11", "2025-01-12"]
    assert result["total_rows_processed"] == 200
    assert mock_flow.call_count == 2


def test_corporate_actions_etl_flow_range_writes_validated_parquet(tmp_path: Path):
    """Verify corporate_actions_etl_flow parses NSE payloads across years and validates Parquet."""
    import json as _json

    def fake_scrape_range(
        start_date, end_date, chunk_days=180, dry_run=False, output_dir=None, **kwargs
    ):
        out = Path(output_dir)
        out.mkdir(parents=True, exist_ok=True)
        payload = [
            {
                "symbol": "MINDA",
                "comp": "Minda Corporation Limited",
                "series": "EQ",
                "faceVal": "2",
                "subject": "Face Value Split From Rs 10/- Per Share To Rs 2/- Per Share",
                "exDate": "05-Jan-2015",
                "recDate": "06-Jan-2015",
                "bcStartDate": "-",
                "bcEndDate": "-",
                "ndStartDate": "-",
                "ndEndDate": "-",
                "caBroadcastDate": None,
                "isin": "INE842C01013",
            },
            {
                "symbol": "MINDA",
                "comp": "Minda Corporation Limited",
                "series": "EQ",
                "faceVal": "2",
                "subject": "Dividend - Rs 0.50 Per Share",
                "exDate": "10-Aug-2015",
                "recDate": "11-Aug-2015",
                "bcStartDate": "-",
                "bcEndDate": "-",
                "ndStartDate": "-",
                "ndEndDate": "-",
                "caBroadcastDate": None,
                "isin": "INE842C01013",
            },
            {
                "symbol": "AKCAPIT",
                "comp": "AK Capital Services Limited",
                "series": "EQ",
                "faceVal": "10",
                "subject": "Interim Dividend - Rs 12 Per Share",
                "exDate": "01-Sep-2026",
                "recDate": "01-Sep-2026",
                "bcStartDate": "-",
                "bcEndDate": "-",
                "ndStartDate": "-",
                "ndEndDate": "-",
                "caBroadcastDate": None,
                "isin": "INE701G01012",
            },
        ]
        (out / "corporate_actions_chunk.json").write_text(_json.dumps(payload), encoding="utf-8")
        return payload

    with patch(
        "champion.orchestration.flows.corporate_actions_flow.CorporateActionsScraper"
    ) as mock_cls:
        scraper = Mock()
        scraper.scrape_range.side_effect = fake_scrape_range
        mock_cls.return_value = scraper

        result = corporate_actions_etl_flow(
            start_date=date(2015, 1, 1),
            end_date=date(2026, 12, 7),
            output_base_path=str(tmp_path / "lake"),
            load_to_clickhouse=False,
        )

    assert result["status"] == "completed"
    assert result["events_processed"] == 3
    assert (
        tmp_path / "lake" / "reference" / "corporate_actions" / "year=2015" / "data.parquet"
    ).exists()
    assert (
        tmp_path / "lake" / "reference" / "corporate_actions" / "year=2026" / "data.parquet"
    ).exists()


def test_new_cli_commands_help_and_list_flows():
    """Verify new CLI commands expose help and list-flows output."""
    for args in (
        ["etl", "symbol-master", "--help"],
        ["etl", "option-chain", "--help"],
        ["etl", "shareholding", "--help"],
        ["etl", "corporate-actions", "--help"],
        ["etl", "mca-financials", "--help"],
        ["orchestrate", "list-flows", "--help"],
        ["orchestrate", "deploy", "--help"],
    ):
        res = runner.invoke(app, args)
        assert res.exit_code == 0, f"CLI failed for {args}: {res.stdout}"

    list_res = runner.invoke(app, ["orchestrate", "list-flows"])
    assert list_res.exit_code == 0
    assert "nse-bhavcopy-etl" in list_res.stdout
    assert "quarterly-financials-etl" in list_res.stdout
    assert "symbol-master-etl" in list_res.stdout
