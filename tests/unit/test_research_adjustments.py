from datetime import date, timedelta

import polars as pl
import pytest
from champion.research.adjustments import apply_adjustments, build_events, candidate_factors


def _actions(rows: list[dict]) -> pl.DataFrame:
    base = {
        "symbol": "X",
        "ex_date": date(2026, 1, 10),
        "action_type": "SPLIT",
        "adjustment_factor": None,
        "split_old_shares": None,
        "split_new_shares": None,
        "bonus_new_shares": None,
        "bonus_existing": None,
        "purpose": None,
    }
    return pl.DataFrame([{**base, **r} for r in rows], infer_schema_length=None)


def _prices(symbol: str, closes: list[float], start: date = date(2026, 1, 1)) -> pl.DataFrame:
    return pl.DataFrame(
        {
            "symbol": [symbol] * len(closes),
            "trade_date": [start + timedelta(days=i) for i in range(len(closes))],
            "close": closes,
        }
    )


def test_candidate_factors_from_each_source() -> None:
    assert candidate_factors({"adjustment_factor": 5}) == [5.0]
    assert candidate_factors({"split_old_shares": 1, "split_new_shares": 2}) == [2.0]
    assert candidate_factors({"bonus_existing": 1, "bonus_new_shares": 1}) == [2.0]
    text = "Face Value Split (Sub-Division) - From Rs 10/- Per Share To Re 1/- Per Share"
    assert candidate_factors({"purpose": text}) == [10.0]
    assert candidate_factors({"adjustment_factor": 1}) == []  # no-op factors ignored


def test_split_scales_history_onto_latest_price() -> None:
    # 5:1 split effective on day index 9 (2026-01-10): 100 -> 20
    closes = [100.0] * 9 + [20.0, 21.0, 22.0]
    events = build_events(_actions([{"adjustment_factor": 5}]))
    out, report = apply_adjustments(_prices("X", closes), events)
    adj = out["adj_close"].to_list()
    assert adj[:9] == pytest.approx([20.0] * 9)
    assert adj[9:] == pytest.approx([20.0, 21.0, 22.0])
    assert report.applied == [("X", date(2026, 1, 10), 5.0)] and not report.rejected


def test_factor_that_disagrees_with_price_is_rejected() -> None:
    closes = [100.0] * 9 + [99.0, 100.0]  # no real drop on the ex-date
    events = build_events(_actions([{"adjustment_factor": 5}]))
    out, report = apply_adjustments(_prices("X", closes), events)
    assert out["adj_close"].to_list() == closes
    assert report.applied == [] and "disagrees" in report.rejected[0][2]


def test_best_candidate_chosen_when_sources_disagree() -> None:
    closes = [100.0] * 9 + [50.0, 51.0]
    events = build_events(
        _actions([{"adjustment_factor": 5, "split_old_shares": 1, "split_new_shares": 2}])
    )
    out, report = apply_adjustments(_prices("X", closes), events)
    assert report.applied[0][2] == 2.0
    assert out["adj_close"].to_list()[0] == pytest.approx(50.0)


def test_two_events_compound_and_other_symbols_untouched() -> None:
    closes = [200.0] * 4 + [100.0] * 4 + [50.0] * 4
    events = build_events(
        _actions(
            [
                {"adjustment_factor": 2, "ex_date": date(2026, 1, 5)},
                {"adjustment_factor": 2, "ex_date": date(2026, 1, 9), "action_type": "BONUS"},
            ]
        )
    )
    prices = pl.concat([_prices("X", closes), _prices("Y", [10.0] * 12)])
    out, report = apply_adjustments(prices, events)
    x = out.filter(pl.col("symbol") == "X")["adj_close"].to_list()
    assert x == pytest.approx([50.0] * 12)
    assert out.filter(pl.col("symbol") == "Y")["adj_close"].to_list() == [10.0] * 12
    assert len(report.applied) == 2


def test_dividends_and_unrelated_actions_never_adjust() -> None:
    events = build_events(_actions([{"action_type": "DIVIDEND", "adjustment_factor": 5}]))
    assert events.is_empty()


def test_same_day_split_and_bonus_compound_across_action_types() -> None:
    # 5:1 split + 1:1 bonus on 2026-01-10 -> 10x combined drop (100 -> 10)
    closes = [100.0] * 9 + [10.0, 10.5, 11.0]
    events = build_events(
        _actions(
            [
                {"action_type": "SPLIT", "split_old_shares": 1, "split_new_shares": 5},
                {"action_type": "BONUS", "bonus_existing": 1, "bonus_new_shares": 1},
            ]
        )
    )
    out, report = apply_adjustments(_prices("X", closes), events)
    adj = out["adj_close"].to_list()
    assert adj[:9] == pytest.approx([10.0] * 9)
    assert report.applied == [("X", date(2026, 1, 10), 10.0)]
    assert not report.rejected


def test_duplicate_same_action_type_rows_are_not_multiplied() -> None:
    # Two separate BONUS rows on the same date (e.g. NCRPS schemes) must not be multiplied (4*5=20)
    events = build_events(
        _actions(
            [
                {"action_type": "BONUS", "bonus_existing": 1, "bonus_new_shares": 3},
                {"action_type": "BONUS", "bonus_existing": 1, "bonus_new_shares": 4},
            ]
        )
    )
    assert events["factors"].to_list()[0] == [4.0, 5.0]
