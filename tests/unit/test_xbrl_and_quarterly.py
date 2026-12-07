"""Unit tests for XBRL / NSE quarterly financial parsing and normalization."""

from datetime import date
import pandas as pd

from champion.orchestration.flows.quarterly_financial_flow import QuarterlyResultsScraper
from champion.parsers.xbrl_parser import parse_nse_results_data, parse_xbrl_bytes


def test_parse_xbrl_bytes_crore_normalization_and_context_selection():
    """Verify OneD/OneI selection, ignoring dimensional segments & FourD YTD for P&L."""
    xml_bytes = b"""<?xml version="1.0" encoding="UTF-8"?>
<xbrli:xbrl xmlns:xbrli="http://www.xbrl.org/2003/instance"
            xmlns:in-bse-fin="http://www.bseindia.com/xbrl/fin/2020-03-31/in-bse-fin"
            xmlns:xbrldi="http://xbrl.org/2006/xbrldi">
  <xbrli:context id="OneD">
    <xbrli:entity><xbrli:identifier scheme="http://www.nseindia.com/NSESymbol">TESTCO</xbrli:identifier></xbrli:entity>
    <xbrli:period><xbrli:startDate>2025-07-01</xbrli:startDate><xbrli:endDate>2025-09-30</xbrli:endDate></xbrli:period>
  </xbrli:context>
  <xbrli:context id="FourD">
    <xbrli:entity><xbrli:identifier scheme="http://www.nseindia.com/NSESymbol">TESTCO</xbrli:identifier></xbrli:entity>
    <xbrli:period><xbrli:startDate>2025-04-01</xbrli:startDate><xbrli:endDate>2025-09-30</xbrli:endDate></xbrli:period>
  </xbrli:context>
  <xbrli:context id="OneI">
    <xbrli:entity><xbrli:identifier scheme="http://www.nseindia.com/NSESymbol">TESTCO</xbrli:identifier></xbrli:entity>
    <xbrli:period><xbrli:instant>2025-09-30</xbrli:instant></xbrli:period>
  </xbrli:context>
  <xbrli:context id="Seg1D">
    <xbrli:entity><xbrli:identifier scheme="http://www.nseindia.com/NSESymbol">TESTCO</xbrli:identifier></xbrli:entity>
    <xbrli:period><xbrli:startDate>2025-07-01</xbrli:startDate><xbrli:endDate>2025-09-30</xbrli:endDate></xbrli:period>
    <xbrli:scenario><xbrldi:explicitMember dimension="in-bse-fin:SegmentAxis">in-bse-fin:Seg1</xbrldi:explicitMember></xbrli:scenario>
  </xbrli:context>
  <xbrli:unit id="INR"><xbrli:measure>iso4217:INR</xbrli:measure></xbrli:unit>
  <xbrli:unit id="INRPerShare"><xbrli:measure>INR/shares</xbrli:measure></xbrli:unit>
  <in-bse-fin:Symbol contextRef="OneD">TESTCO</in-bse-fin:Symbol>
  <in-bse-fin:ScripCode contextRef="OneD">500123</in-bse-fin:ScripCode>
  <in-bse-fin:NameOfTheCompany contextRef="OneD">Test Company Limited</in-bse-fin:NameOfTheCompany>
  <in-bse-fin:NatureOfReportStandaloneConsolidated contextRef="OneD">Consolidated</in-bse-fin:NatureOfReportStandaloneConsolidated>
  <in-bse-fin:WhetherResultsAreAuditedOrUnaudited contextRef="OneD">Unaudited</in-bse-fin:WhetherResultsAreAuditedOrUnaudited>
  <in-bse-fin:DateOfEndOfReportingPeriod contextRef="OneD">2025-09-30</in-bse-fin:DateOfEndOfReportingPeriod>
  <in-bse-fin:RevenueFromOperations contextRef="FourD" unitRef="INR" decimals="-5">9000000000.00</in-bse-fin:RevenueFromOperations>
  <in-bse-fin:RevenueFromOperations contextRef="Seg1D" unitRef="INR" decimals="-5">1200000000.00</in-bse-fin:RevenueFromOperations>
  <in-bse-fin:RevenueFromOperations contextRef="OneD" unitRef="INR" decimals="-5">5000000000.00</in-bse-fin:RevenueFromOperations>
  <in-bse-fin:ProfitLossForPeriod contextRef="OneD" unitRef="INR" decimals="-5">500000000.00</in-bse-fin:ProfitLossForPeriod>
  <in-bse-fin:BasicEarningsLossPerShareFromContinuingOperations contextRef="OneD" unitRef="INRPerShare" decimals="INF">12.5</in-bse-fin:BasicEarningsLossPerShareFromContinuingOperations>
  <in-bse-fin:Assets contextRef="OneI" unitRef="INR" decimals="-5">10000000000.00</in-bse-fin:Assets>
  <in-bse-fin:Equity contextRef="OneI" unitRef="INR" decimals="-5">5000000000.00</in-bse-fin:Equity>
  <in-bse-fin:CashFlowsFromUsedInOperatingActivities contextRef="FourD" unitRef="INR" decimals="-5">800000000.00</in-bse-fin:CashFlowsFromUsedInOperatingActivities>
</xbrli:xbrl>
"""
    parsed = parse_xbrl_bytes(xml_bytes)
    assert parsed["symbol"] == "TESTCO"
    assert parsed["company_name"] == "Test Company Limited"
    assert parsed["statement_type"] == "CONSOLIDATED"
    assert parsed["audited_status"] == "Un-Audited"
    assert parsed["period_end_date"] == date(2025, 9, 30)
    # 5,000,000,000 INR = 500.0 Crores even though decimals=-5 (Lakhs)
    assert parsed["revenue_from_operations"] == 500.0
    assert parsed["profit_loss_for_period"] == 50.0
    assert parsed["basic_earnings_loss_per_share_from_continuing_operations"] == 12.5
    assert parsed["total_assets"] == 1000.0
    assert parsed["equity"] == 500.0
    # FourD cashflow fallback preserved
    assert parsed["cash_flows_from_operating_activities"] == 80.0
    # ScripCode stored cleanly as string in metadata, never divided
    assert parsed["metadata"]["scrip_code"] == "500123"
    assert parsed["net_margin"] == 10.0


def test_parse_xbrl_bytes_missing_declared_oned_context_2018_legacy():
    """Verify 2018-2019 NSE XMLs omitting <context id='OneD'> parse cleanly."""
    xml_bytes = b"""<?xml version="1.0" encoding="UTF-8"?>
<xbrli:xbrl xmlns:xbrli="http://www.xbrl.org/2003/instance"
            xmlns:in-bse-fin="http://www.bseindia.com/xbrl/fin/2018-03-31/in-bse-fin">
  <xbrli:unit id="INR"><xbrli:measure>iso4217:INR</xbrli:measure></xbrli:unit>
  <in-bse-fin:Symbol contextRef="OneD">LEGACYCO</in-bse-fin:Symbol>
  <in-bse-fin:DateOfEndOfReportingPeriod contextRef="OneD">2018-12-31</in-bse-fin:DateOfEndOfReportingPeriod>
  <in-bse-fin:RevenueFromOperations contextRef="OneD" unitRef="INR" decimals="-7">1600000000000.00</in-bse-fin:RevenueFromOperations>
  <in-bse-fin:ProfitLossForThePeriod contextRef="OneD" unitRef="INR" decimals="-7">100000000000.00</in-bse-fin:ProfitLossForThePeriod>
</xbrli:xbrl>
"""
    parsed = parse_xbrl_bytes(xml_bytes)
    assert parsed["symbol"] == "LEGACYCO"
    assert parsed["period_end_date"] == date(2018, 12, 31)
    assert parsed["revenue_from_operations"] == 160000.0
    assert parsed["profit_loss_for_period"] == 10000.0


def test_parse_nse_results_data_lakhs_to_crores_and_nonzero_eps():
    """Verify 2015-2018 results-data JSON scales Lakhs -> Crores and ignores placeholder '0' EPS."""
    payload = {
        "conNonCon": "Consolidated",
        "filingDate": "24-Jan-2018 19:00",
        "periodEndDT": "31-Dec-2017",
        "longname": "Example Corp Limited",
        "resultsData2": {
            "re_net_sale": "100000",  # 1,000 Cr
            "re_net_profit": "12500",  # 125 Cr
            "re_basic_eps": "0",
            "re_basic_eps_for_cont_dic_opr": "13.4",
            "re_diluted_eps": "0",
            "re_dilut_eps_for_cont_dic_opr": "13.39",
        },
    }
    parsed = parse_nse_results_data(payload, master_meta={"symbol": "EXAMPLE"})
    assert parsed["symbol"] == "EXAMPLE"
    assert parsed["statement_type"] == "CONSOLIDATED"
    assert parsed["period_end_date"] == date(2017, 12, 31)
    assert parsed["revenue_from_operations"] == 1000.0
    assert parsed["profit_loss_for_period"] == 125.0
    assert parsed["basic_earnings_loss_per_share_from_continuing_operations"] == 13.4
    assert parsed["diluted_earnings_loss_per_share_from_continuing_operations"] == 13.39


def test_normalize_master_dataframe_unifies_legacy_and_integrated():
    """Verify master normalizer keeps exact symbol, cleans '-/' XBRL URLs, and maps statement types."""
    scraper = QuarterlyResultsScraper()
    raw = pd.DataFrame(
        [
            {
                "symbol": "RELIANCE",
                "companyName": "Reliance Industries Limited",
                "toDate": "31-Dec-2024",
                "filingDate": "16-Jan-2025 20:20",
                "consolidated": "Non-Consolidated",
                "audited": "Un-Audited",
                "xbrl": "https://nsearchives.nseindia.in/corporate/xbrl/INDAS_1.xml",
                "_api_source": "legacy",
            },
            {
                "symbol": "SBIN",
                "cmName": "State Bank of India",
                "qe_Date": "30-SEP-2026",
                "creation_Date": "03-Nov-2026 15:23:17",
                "consolidated": "Consolidated",
                "audited": "Un-Audited",
                "xbrl": "https://nsearchives.nseindia.in/corporate/xbrl/-",
                "_api_source": "integrated",
            },
        ]
    )
    norm = scraper.normalize_master_dataframe(raw)
    assert list(norm["symbol"]) == ["RELIANCE", "SBIN"]
    assert list(norm["statement_type"]) == ["STANDALONE", "CONSOLIDATED"]
    assert list(norm["period_end_date"]) == [date(2024, 12, 31), date(2026, 9, 30)]
    assert norm.iloc[0]["xbrl_url"].endswith("INDAS_1.xml")
    assert norm.iloc[1]["xbrl_url"] is None
