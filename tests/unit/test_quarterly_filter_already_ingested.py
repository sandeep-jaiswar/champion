"""filter_already_ingested must not break a flow when ClickHouse is unreachable."""

import pandas as pd
from champion.orchestration.flows.quarterly_financial_flow import filter_already_ingested


def _frame() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "symbol": ["TCS", "INFY"],
            "period_end_date": ["31-03-2025", "31-03-2025"],
            "statement_type": ["Standalone", "Standalone"],
        }
    )


def test_unreachable_clickhouse_keeps_every_row(monkeypatch):
    import clickhouse_connect

    def boom(**_kwargs):
        raise ConnectionError("clickhouse is down")

    monkeypatch.setattr(clickhouse_connect, "get_client", boom)
    df, skipped = filter_already_ingested(_frame())
    assert skipped == 0 and len(df) == 2


def test_required_check_raises_when_clickhouse_is_unreachable(monkeypatch):
    """A load run must not proceed without knowing which filings are already stored."""
    import clickhouse_connect
    import pytest

    def boom(**_kwargs):
        raise ConnectionError("clickhouse is down")

    monkeypatch.setattr(clickhouse_connect, "get_client", boom)
    with pytest.raises(ConnectionError):
        filter_already_ingested(_frame(), required=True)


def test_drops_rows_already_stored(monkeypatch):
    import datetime as dt

    import clickhouse_connect

    class Result:
        result_rows = [("TCS", dt.date(2025, 3, 31), "Standalone")]

    class Client:
        def query(self, *_args, **_kwargs):
            return Result()

    monkeypatch.setattr(clickhouse_connect, "get_client", lambda **_kw: Client())
    df, skipped = filter_already_ingested(_frame())
    assert skipped == 1 and df["symbol"].tolist() == ["INFY"]


def test_empty_frame_is_returned_untouched():
    empty = pd.DataFrame(columns=["symbol", "period_end_date", "statement_type"])
    df, skipped = filter_already_ingested(empty)
    assert skipped == 0 and df.empty
