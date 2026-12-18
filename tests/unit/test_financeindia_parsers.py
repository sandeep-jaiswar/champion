from datetime import date

import pytest
from champion.providers.financeindia_parsers import (
    NotPublished,
    ProviderUnavailable,
    RateLimitedClient,
    is_flagged,
    parse_date,
    parse_delivery,
    parse_fii_dii,
    parse_index_eod,
    parse_quote,
    parse_surveillance,
    to_float,
)


def test_number_and_date_parsing_handles_exchange_formats() -> None:
    assert to_float("1,234.50") == 1234.5 and to_float("-.9") == -0.9 and to_float(" 7 ") == 7.0
    assert (
        to_float("") is None
        and to_float("-") is None
        and to_float(None) is None
        and to_float("abc") is None
    )
    assert (
        parse_date("16-Dec-2026")
        == date(2026, 12, 16)
        == parse_date("16-DEC-2026")
        == parse_date("16-12-2026")
    )
    assert parse_date("2026-12-16") == date(2026, 12, 16) and parse_date("nonsense") is None


def test_delivery_parser_maps_columns_and_skips_bad_rows() -> None:
    table = {
        "SYMBOL": ["INFY", " ", "TCS"],
        "SERIES": ["EQ", "EQ", "EQ"],
        "DATE1": ["16-Dec-2026"] * 3,
        "CLOSE_PRICE": ["1127.80", "1", "2562.1"],
        "TTL_TRD_QNTY": ["11682131", "1", "100"],
        "TURNOVER_LACS": ["131706.20", "1", "2"],
        "NO_OF_TRADES": ["214963", "1", "5"],
        "DELIV_QTY": ["5822312", "0", "-"],
        "DELIV_PER": ["49.84", "0", "-"],
    }
    rows = parse_delivery(table)
    assert [r["symbol"] for r in rows] == ["INFY", "TCS"]
    assert (
        rows[0]["deliv_pct"] == 49.84
        and rows[0]["deliv_qty"] == 5822312
        and rows[0]["trade_date"] == date(2026, 12, 16)
    )
    assert rows[1]["deliv_qty"] is None and rows[1]["deliv_pct"] is None


def test_index_parser_uppercases_names_and_reads_valuation() -> None:
    table = {
        "Index Name": ["Nifty 50"],
        "Index Date": ["16-12-2026"],
        "Open Index Value": ["25791.15"],
        "High Index Value": ["25880.4"],
        "Low Index Value": ["25637"],
        "Closing Index Value": ["25666.7"],
        "Points Change": ["-233.9"],
        "Change(%)": ["-.9"],
        "Volume": ["262854467"],
        "Turnover (Rs. Cr.)": ["25679.03"],
        "P/E": ["20.91"],
        "P/B": ["3.15"],
        "Div Yield": ["1.33"],
    }
    (row,) = parse_index_eod(table)
    assert row["index_name"] == "NIFTY 50" and row["close"] == 25666.7 and row["change_pct"] == -0.9
    assert row["pe"] == 20.91 and row["div_yield"] == 1.33 and row["volume"] == 262854467


def test_surveillance_100_means_not_flagged_and_other_values_are_stages() -> None:
    table = {
        "Symbol": ["INFY", "JUNK"],
        "Series": ["EQ", "BE"],
        "Status": ["A", "A"],
        "ScripCode": ["NA", "NA"],
        "GSM": ["100", "2"],
        "ESM": ["100", "1"],
        "Pledge": ["100", "100"],
        "Long_Term_Additional_Surveillance_Measure (Long Term ASM)": ["100", "4"],
        "Scrip PE is greater than 50 (4 trailing quarters)": ["100", "0"],
        "Close to Close price movement greater than 25perc in previous 5 trading days": [
            "100",
            "0",
        ],
    }
    clean, bad = parse_surveillance(table, date(2026, 12, 16))
    assert (
        clean["gsm_stage"] is None
        and clean["esm_stage"] is None
        and not is_flagged(clean)
        and clean["other_flags"] == ""
    )
    assert (
        bad["gsm_stage"] == 2
        and bad["esm_stage"] == 1
        and bad["asm_long_stage"] == 4
        and is_flagged(bad)
    )
    assert bad["pe_over_50_flag"] == 0  # value 0 is a real flag, not "absent"
    assert "Close to Close" in bad["other_flags"]


def test_soft_notices_alone_do_not_count_as_flagged() -> None:
    table = {
        "Symbol": ["X"],
        "Series": ["EQ"],
        "Status": ["A"],
        "Scrip PE is greater than 50 (4 trailing quarters)": ["0"],
        "Loss making": ["0"],
    }
    (row,) = parse_surveillance(table, date(2026, 12, 16))
    assert row["pe_over_50_flag"] == 0 and row["loss_making_flag"] == 0 and not is_flagged(row)


def test_quote_parser_extracts_classification_or_none() -> None:
    quote = {
        "metaData": {"isinCode": "INE009A01021"},
        "secInfo": {
            "macro": "Information Technology",
            "sector": "Information Technology",
            "industryInfo": "IT - Software",
            "basicIndustry": "Computers - Software & Consulting",
            "pdSectorPe": "14.03",
            "pdSymbolPe": "14.44",
            "pdSectorInd": "NIFTY IT  ",
            "secStatus": "Listed",
            "isSuspended": "Active",
            "listingDate": "08-Feb-1995 00:00:00",
            "indexList": ["NIFTY 50", "NIFTY IT"],
        },
    }
    row = parse_quote("INFY", quote)
    assert row["sector"] == "Information Technology" and row["basic_industry"].startswith(
        "Computers"
    )
    assert (
        row["sector_pe"] == 14.03
        and row["sector_index"] == "NIFTY IT"
        and row["listing_date"] == date(1995, 2, 8)
    )
    assert row["index_list"] == ["NIFTY 50", "NIFTY IT"]
    assert parse_quote("ETF", {"secInfo": {}, "metaData": {}}) is None


def test_fii_dii_parser_reads_objects() -> None:
    class Item:
        date, category, buy_value, sell_value, net_value = (
            "17-Dec-2026",
            "FII/FPI",
            14220.8,
            12748.14,
            1472.66,
        )

    (row,) = parse_fii_dii([Item()])
    assert row == {
        "flow_date": date(2026, 12, 17),
        "category": "FII/FPI",
        "buy_value": 14220.8,
        "sell_value": 12748.14,
        "net_value": 1472.66,
    }


class FakeClient:
    def __init__(self, script):
        self.script, self.calls = list(script), 0

    def get_equity_quote(self, symbol):
        self.calls += 1
        item = self.script.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def _provider(script):
    waits: list[float] = []
    clock = {"t": 0.0}
    p = RateLimitedClient(
        FakeClient(script),
        min_interval=1.5,
        sleep=lambda s: (waits.append(s), clock.__setitem__("t", clock["t"] + s)),
        clock=lambda: clock["t"],
    )
    return p, waits


def test_calls_are_spaced_and_a_404_is_not_published_and_never_retried() -> None:
    p, waits = _provider([{"ok": 1}, {"ok": 2}])
    p.quote("A"), p.quote("B")
    assert sum(waits) >= 1.5 - 1e-9  # second call waited out the minimum gap

    q, _ = _provider([Exception("StatusCodeError: HTTP 404: Not Found")])
    with pytest.raises(NotPublished):
        q.quote("X")
    assert q._client.calls == 1


def test_throttling_is_retried_with_backoff_then_gives_up() -> None:
    p, waits = _provider([Exception("RateLimitError: HTTP 429"), {"ok": True}])
    assert p.quote("A") == {"ok": True} and any(w >= 2.0 for w in waits)

    stuck, _ = _provider([Exception("HTTP 429")] * 6)
    with pytest.raises(ProviderUnavailable):
        stuck.quote("A")
    assert stuck._client.calls == 4  # initial try + 3 retries, no hammering

    other, _ = _provider([ValueError("bad payload")])
    with pytest.raises(ValueError):
        other.quote("A")
    assert other._client.calls == 1
