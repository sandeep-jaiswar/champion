"""Unit tests for typed, read-only research repositories."""

from datetime import date, datetime

import pytest
from champion.research.repositories.clickhouse import ClickHouseResearchRepository


class Result:
    def __init__(self, rows):
        self.result_rows = rows


class FakeClient:
    def __init__(self, rows=()):
        self.rows = list(rows)
        self.calls = []

    def query(self, query, parameters=None):
        self.calls.append((query, parameters or {}))
        return Result(self.rows)


def test_prices_use_fixed_projection_and_parameterized_values():
    client = FakeClient(
        [
            (
                "INFY",
                "123",
                date(2024, 1, 2),
                100,
                105,
                99,
                103,
                10,
                1000,
                "nse",
                "v1",
                "e1",
                datetime(2024, 1, 3),
            ),
        ]
    )
    repo = ClickHouseResearchRepository(client, dataset_version="snapshot-1")

    response = repo.get_prices("infy", from_date=date(2024, 1, 1), limit=10)

    query, params = client.calls[0]
    assert "FROM champion.normalized_equity_ohlc" in query
    assert "{symbol:String}" in query
    assert "INFY" not in query
    assert params["symbol"] == "INFY"
    assert params["from_date"] == date(2024, 1, 1)
    assert response.data[0]["close"] == 103
    assert response.lineage[0].dataset_version == "snapshot-1"
    assert response.meta.result_count == 1


def test_financials_map_typed_rows_and_reject_unknown_statement_type():
    client = FakeClient([tuple(range(18))])
    repo = ClickHouseResearchRepository(client)

    response = repo.get_financials("TCS", statement_type="consolidated")

    assert response.data[0]["symbol"] == 0
    assert response.data[0]["eps"] == 10
    assert client.calls[0][1]["statement_type"] == "CONSOLIDATED"
    with pytest.raises(ValueError, match="STANDALONE or CONSOLIDATED"):
        repo.get_financials("TCS", statement_type="anything")


def test_corporate_actions_and_indices_are_read_only_envelopes():
    client = FakeClient([tuple(range(22))])
    repo = ClickHouseResearchRepository(client)
    actions = repo.get_corporate_actions("RELIANCE")
    assert actions.data[0]["action_type"] == 3
    assert "INSERT" not in client.calls[0][0].upper()

    client.rows = [tuple(range(15))]
    constituents = repo.get_indices("NIFTY50", as_of_date=date(2024, 1, 1))
    assert constituents.data[0]["weight"] == 4
    assert constituents.meta.data_as_of == date(2024, 1, 1)
    assert client.calls[1][1]["index_name"] == "NIFTY50"


def test_limits_dates_and_identifiers_are_bounded():
    client = FakeClient()
    with pytest.raises(ValueError):
        ClickHouseResearchRepository(client, database="champion; DROP TABLE x")
    repo = ClickHouseResearchRepository(client)
    with pytest.raises(ValueError):
        repo.get_prices("INFY", limit=5001)
    with pytest.raises(ValueError):
        repo.get_prices("INFY", from_date=date(2024, 2, 1), to_date=date(2024, 1, 1))


def test_metadata_describes_only_allowlisted_datasets():
    response = ClickHouseResearchRepository(FakeClient()).get_metadata()
    assert response.data["read_only"] is True
    assert set(response.data["datasets"]) == {
        "prices",
        "financials",
        "corporate_actions",
        "indices",
        "profile",
        "macro",
        "factors",
    }


def test_resolve_instrument_is_parameterized_and_escapes_wildcards():
    client = FakeClient([("INFY", "Infosys Limited", "INE009A01021", "IT", 1, 0)])
    repo = ClickHouseResearchRepository(client)
    out = repo.resolve_instrument("50%_off'; DROP TABLE x;--")
    query, params = client.calls[0]
    assert "DROP" not in query and "50" not in query
    assert params["pattern"].startswith("%50\\%\\_off")
    assert out.data[0]["symbol"] == "INFY"


def test_screen_peers_rejects_unknown_filter_and_binds_values():
    client = FakeClient([(date(2026, 12, 14), "Name", "IT", 10.0, 20.0)])
    repo = ClickHouseResearchRepository(client)
    with pytest.raises(ValueError):
        repo.screen_peers({"sector; DROP": "x"})
    repo.screen_peers({"sector": "IT", "min_market_cap": 5})
    query, params = client.calls[-1]
    assert params["sector"] == "IT" and params["min_cap"] == 5.0
    assert "'IT'" not in query


def test_lineage_only_allows_known_datasets():
    repo = ClickHouseResearchRepository(FakeClient())
    with pytest.raises(ValueError):
        repo.get_lineage("users")


def test_index_constituents_return_only_latest_snapshot():
    client = FakeClient()
    ClickHouseResearchRepository(client).get_indices(index_name="nifty50")
    query, params = client.calls[0]
    assert "max(effective_date)" in query and params["index_name"] == "NIFTY50"


def test_financials_read_collapses_unmerged_duplicates():
    client = FakeClient()
    ClickHouseResearchRepository(client).get_financials("INFY")
    assert " FINAL" in client.calls[0][0]


def test_screen_stocks_is_allowlisted_parameterized_and_bounded():
    client = FakeClient()
    repo = ClickHouseResearchRepository(client)
    repo.screen_stocks(
        "momentum",
        {"sector": "IT'; DROP TABLE x;--", "min_roe": 15, "above_sma_200": True},
        limit=5,
    )
    query, params = client.calls[0]
    assert "DROP" not in query and params["sector"].startswith("IT'")
    assert params["min_roe"] == 15.0 and params["limit"] == 5
    assert "s.in_universe = 1" in query and "max_1d_move" in query
    assert "ORDER BY rank_score DESC" in query
    with pytest.raises(ValueError, match="style"):
        repo.screen_stocks("hot-tips", {})
    with pytest.raises(ValueError, match="unsupported filters"):
        repo.screen_stocks("blend", {"order_by": "x; DROP TABLE y"})
    with pytest.raises(ValueError):
        repo.screen_stocks("blend", {}, limit=10**6)


def test_screen_stocks_can_include_suspect_price_series():
    client = FakeClient()
    ClickHouseResearchRepository(client).screen_stocks("blend", {"include_suspect_prices": True})
    assert "max_1d_move" not in client.calls[0][0]


def test_get_factors_is_parameterized_and_returns_empty_dict_when_missing():
    client = FakeClient([])
    env = ClickHouseResearchRepository(client).get_factors("infy'; DROP TABLE x;--")
    query, params = client.calls[0]
    assert env.data == {} and "DROP" not in query
    assert params["symbol"] == "INFY'; DROP TABLE X;--" and "factor_snapshot" in query
