"""Unit tests for split/bonus corporate-action price adjustment and ML metrics."""

from __future__ import annotations

from datetime import date

import numpy as np
import pandas as pd
import polars as pl
from champion.corporate_actions.price_adjuster import (
    apply_split_bonus_adjustments,
    build_split_bonus_factors,
    parse_split_bonus_factor_from_purpose,
)
from champion.ml.real_data_pipeline import (
    _compute_portfolio_metrics,
    _solve_max_sharpe_shrunk,
    summarize_yearly_backtest,
)


def test_parse_split_bonus_factor_from_purpose() -> None:
    """Verify face-value split and bonus ratio parsing across NSE purpose formats."""
    assert (
        parse_split_bonus_factor_from_purpose(
            "Face Value Split (Sub-Division) - From Rs 2/- Per Share To Re 1/- Per Share",
            "SPLIT",
        )
        == 2.0
    )
    assert (
        parse_split_bonus_factor_from_purpose(
            "Face Value Split From Rs 10 To Rs 2",
            "SPLIT",
        )
        == 5.0
    )
    assert (
        parse_split_bonus_factor_from_purpose(
            "Bonus 1:1",
            "BONUS",
        )
        == 2.0
    )
    assert (
        parse_split_bonus_factor_from_purpose(
            "Bonus 1:1 / Face Value Split From Rs 10 To Rs 5",
            "SPLIT",
        )
        == 4.0
    )
    assert parse_split_bonus_factor_from_purpose("Interim Dividend - Rs 5/-", "DIVIDEND") == 1.0


def test_build_split_bonus_factors_dedup_and_cumulative() -> None:
    """Verify multiple events compound without double counting and duplicates collapse."""
    ca_df = pl.DataFrame(
        {
            "symbol": ["ABC", "ABC", "ABC"],
            "ex_date": ["2022-05-10", "2022-05-10", "2024-10-28"],
            "action_type": ["SPLIT", "SPLIT", "BONUS"],
            "adjustment_factor": [1.0, 1.0, 2.0],
            "purpose": [
                "Face Value Split From Rs 10/- To Rs 2/-",
                "Face Value Split From Rs 10/- To Rs 2/-",
                "Bonus 1:1",
            ],
        }
    )

    factors = build_split_bonus_factors(ca_df).sort("ex_date")
    assert len(factors) == 2
    assert factors["event_factor"].to_list() == [5.0, 2.0]
    assert factors["cumulative_factor"].to_list() == [10.0, 2.0]


def test_apply_split_bonus_adjustments_continuity_and_volume() -> None:
    """Verify pre-ex-date OHLC prices divide and volumes multiply by cumulative factor."""
    ohlc_df = pl.DataFrame(
        {
            "symbol": ["RELIANCE", "RELIANCE", "RELIANCE", "RELIANCE"],
            "trade_date": [20241024, 20241025, 20241028, 20241029],
            "prev_close": [2670.0, 2680.0, 2660.0, 1335.0],
            "open": [2675.0, 2685.0, 1337.0, 1330.0],
            "high": [2690.0, 2690.0, 1345.0, 1342.0],
            "low": [2660.0, 2650.0, 1325.0, 1325.0],
            "close": [2680.0, 2660.0, 1335.0, 1340.0],
            "volume": [1_000_000, 1_200_000, 2_100_000, 2_000_000],
        }
    )
    ca_df = pl.DataFrame(
        {
            "symbol": ["RELIANCE"],
            "ex_date": ["2024-10-28"],
            "action_type": ["BONUS"],
            "adjustment_factor": [2.0],
            "purpose": ["Bonus 1:1"],
        }
    )

    adj = apply_split_bonus_adjustments(ohlc_df, ca_df).sort("trade_date")
    assert adj["ca_adjustment_factor"].to_list() == [2.0, 2.0, 1.0, 1.0]
    assert adj["close"].to_list() == [1340.0, 1330.0, 1335.0, 1340.0]
    assert adj["volume"].to_list() == [2_000_000.0, 2_400_000.0, 2_100_000.0, 2_000_000.0]


def test_apply_split_bonus_adjustments_ohlc_jump_fallback() -> None:
    """Verify OHLC prev_close/open jump fallback recovers missing split factors."""
    ohlc_df = pl.DataFrame(
        {
            "symbol": ["XYZ", "XYZ"],
            "trade_date": [20230601, 20230602],
            "prev_close": [990.0, 1000.0],
            "open": [995.0, 200.0],
            "high": [1005.0, 205.0],
            "low": [985.0, 198.0],
            "close": [1000.0, 202.0],
            "volume": [100_000, 500_000],
        }
    )
    ca_df = pl.DataFrame(
        {
            "symbol": ["XYZ"],
            "ex_date": ["2023-06-02"],
            "action_type": ["SPLIT"],
            "adjustment_factor": [1.0],
            "purpose": ["Face Value Split (Sub-Division)"],
        }
    )

    adj = apply_split_bonus_adjustments(ohlc_df, ca_df).sort("trade_date")
    assert adj["ca_adjustment_factor"].to_list() == [5.0, 1.0]
    assert adj["close"].to_list() == [200.0, 202.0]


def test_portfolio_metrics_and_shrunk_mpt() -> None:
    """Verify portfolio metric math and shrunk MPT weight constraints."""
    stats = _compute_portfolio_metrics([0.02, -0.01, 0.03, 0.01], periods_per_year=12.0)
    assert stats["total_return"] > 0.04
    assert stats["max_drawdown"] < 0.0
    assert stats["win_rate"] == 0.75

    rng = np.random.default_rng(42)
    rets = pd.DataFrame(
        rng.normal(0.0005, 0.015, size=(120, 6)),
        columns=[f"SYM{i}" for i in range(6)],
        index=pd.date_range(date(2024, 1, 1), periods=120, freq="B"),
    )
    weights, p_ret, p_vol, p_sharpe = _solve_max_sharpe_shrunk(
        rets, risk_free_rate=0.06, max_weight=0.25
    )
    assert abs(float(weights.sum()) - 1.0) < 1e-6
    assert np.all(weights >= -1e-8)
    assert np.all(weights <= 0.25 + 1e-6)
    assert p_vol > 0.0
    assert np.isfinite(p_ret) and np.isfinite(p_sharpe)


def test_summarize_yearly_backtest() -> None:
    """Verify yearly summary aggregation produces accurate per-year metrics."""
    bt_df = pd.DataFrame(
        {
            "trade_date": ["2015-07-03", "2015-07-10", "2016-01-08", "2016-01-15"],
            "gross_ret": [0.02, 0.01, -0.01, 0.03],
            "net_ret": [0.018, 0.008, -0.012, 0.028],
            "universe_ret": [0.01, 0.005, -0.005, 0.01],
            "ls_spread": [0.02, 0.01, -0.01, 0.03],
            "rank_ic": [0.05, 0.03, -0.02, 0.06],
            "turnover": [0.5, 0.5, 0.5, 0.5],
        }
    )
    yearly = summarize_yearly_backtest(bt_df, periods_per_year=50.4)
    assert yearly["year"].tolist() == [2015, 2016]
    assert yearly["n_rebalances"].tolist() == [2, 2]
    assert abs(yearly["net_return"].iloc[0] - ((1.018 * 1.008) - 1.0)) < 1e-9
    assert abs(yearly["mean_rank_ic"].iloc[1] - 0.02) < 1e-9
