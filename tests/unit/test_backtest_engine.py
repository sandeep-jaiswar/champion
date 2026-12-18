from datetime import date, timedelta

import numpy as np
import pandas as pd
import polars as pl
import pytest
from champion.backtest.costs import IndiaDeliveryCosts
from champion.backtest.engine import (
    StrategyConfig,
    average_turnover,
    monthly_hit_rate,
    performance_stats,
    run_backtest,
    select_picks,
    to_effective_dates,
)

from ._backtest_world import CFG, _bdays, _world


def test_select_picks_takes_top_n_by_score_each_date_with_stable_ties() -> None:
    history, _ = _world(informative=True)
    picks = select_picks(history, CFG)
    assert picks.group_by("as_of").len()["len"].unique().to_list() == [5]
    first = picks.filter(pl.col("as_of") == picks["as_of"].min()).sort("rank")
    assert first["symbol"].to_list() == ["S29", "S28", "S27", "S26", "S25"]


def test_suspect_prices_and_illiquid_names_are_excluded() -> None:
    history, _ = _world(informative=True)
    history = history.with_columns(
        pl.when(pl.col("symbol") == "S29")
        .then(0.9)
        .otherwise(pl.col("max_1d_move"))
        .alias("max_1d_move"),
        pl.when(pl.col("symbol") == "S28")
        .then(False)
        .otherwise(pl.col("in_universe"))
        .alias("in_universe"),
    )
    chosen = set(select_picks(history, CFG)["symbol"].to_list())
    assert "S29" not in chosen and "S28" not in chosen
    kept = select_picks(
        history, StrategyConfig(**{**CFG.__dict__, "exclude_suspect_prices": False})
    )
    assert "S29" in set(kept["symbol"].to_list())


def test_orders_are_effective_on_the_next_trading_day() -> None:
    days = _bdays(date(2024, 1, 1), 30)
    mapping = to_effective_dates([days[5], days[-1]], days)
    assert mapping == {days[5]: days[6]}  # last day has no next day, so it is dropped


def test_informative_signal_beats_universe_and_noise_does_not() -> None:
    history, prices = _world(informative=True)
    good = run_backtest(history, prices, CFG)
    assert good.stats["total_return"] > good.stats["benchmark_total_return"]
    assert good.stats["monthly_hit_rate"] > 0.6

    noisy_history, prices2 = _world(informative=False, seed=7)
    noise = run_backtest(noisy_history, prices2, CFG)
    # a random pick should not systematically beat the universe: well below the informative edge
    assert (noise.stats["excess_cagr"]) < (good.stats["excess_cagr"]) - 0.05


def test_costs_reduce_returns_and_are_reported() -> None:
    history, prices = _world(informative=True)
    result = run_backtest(history, prices, CFG)
    assert result.stats["cost_drag_cagr"] > 0
    assert result.stats["total_fees_inr"] > 0
    free = IndiaDeliveryCosts(
        stt_rate=0,
        exchange_txn_rate=0,
        sebi_rate=0,
        stamp_duty_rate=0,
        dp_charge_sell_inr=0,
        slippage_rate=0,
    )
    cheap = run_backtest(history, prices, CFG, costs=free)
    assert cheap.stats["cost_drag_cagr"] == pytest.approx(0.0, abs=1e-6)


def test_no_trades_before_first_signal_and_equal_start_level() -> None:
    history, prices = _world(informative=True)
    result = run_backtest(history, prices, CFG)
    first_signal = min(select_picks(history, CFG)["as_of"].to_list())
    assert result.equity.index[0].date() <= first_signal + timedelta(days=7)
    assert result.equity.iloc[0].round(6).nunique() == 1  # all series start at 100


def test_performance_stats_known_values() -> None:
    idx = pd.date_range("2024-01-01", periods=253, freq="B")
    equity = pd.Series(100 * np.linspace(1, 1.21, 253), index=idx)  # steady uptrend
    s = performance_stats(equity, risk_free=0.0)
    assert s["total_return"] == pytest.approx(0.21)
    assert s["max_drawdown"] == pytest.approx(0.0, abs=1e-12)
    dd = pd.Series([100, 120, 90, 100.0], index=pd.date_range("2024-01-01", periods=4, freq="D"))
    assert performance_stats(dd, 0.0)["max_drawdown"] == pytest.approx(-0.25)


def test_turnover_and_hit_rate() -> None:
    picks = pl.DataFrame(
        {"as_of": [date(2024, 1, 31)] * 2 + [date(2024, 2, 29)] * 2, "symbol": ["A", "B", "A", "C"]}
    )
    assert average_turnover(picks) == pytest.approx(0.5)
    idx = pd.date_range("2024-01-01", periods=90, freq="D")
    up, flat = pd.Series(np.linspace(100, 130, 90), index=idx), pd.Series(100.0, index=idx)
    assert monthly_hit_rate(up, flat) == 1.0


def test_validation_rejects_bad_config() -> None:
    for bad in (
        {"style": "astrology"},
        {"top_n": 1},
        {"every_months": 5},
        {"start": date(2026, 1, 1), "end": date(2025, 1, 1)},
    ):
        with pytest.raises(ValueError):
            StrategyConfig(**{**CFG.__dict__, **bad}).validate()


def test_first_trades_happen_after_the_signal_date_not_on_it() -> None:
    history, prices = _world(informative=True)
    result = run_backtest(history, prices, CFG)
    first_signal = min(select_picks(history, CFG)["as_of"].to_list())
    first_trade = pd.Timestamp(result.transactions.index.get_level_values("Date").min()).date()
    assert first_trade > first_signal
    # and it is the very next trading day
    assert (
        first_trade
        == to_effective_dates([first_signal], [d.date() for d in prices.index])[first_signal]
    )


def test_random_baseline_separates_signal_from_noise() -> None:
    history, prices = _world(informative=True)
    good = run_backtest(history, prices, CFG, baseline_draws=200)
    assert good.stats["beats_random_share"] > 0.95
    assert (
        good.stats["random_p05_cagr"]
        < good.stats["random_median_cagr"]
        < good.stats["random_p95_cagr"]
    )
    noisy_history, prices2 = _world(informative=False, seed=11)
    noise = run_backtest(noisy_history, prices2, CFG, baseline_draws=200)
    assert 0.02 < noise.stats["beats_random_share"] < 0.98  # indistinguishable from random


def test_yearly_returns_are_calendar_year_compounded() -> None:
    idx = pd.date_range("2023-06-01", "2025-03-31", freq="B")
    eq = pd.DataFrame({"strategy": 100.0, "benchmark": 100.0}, index=idx)
    eq.loc["2024-01-01":, "strategy"] = 110.0  # +10% lands in 2024
    eq.loc["2025-01-01":, "strategy"] = 99.0
    from champion.backtest.engine import yearly_returns

    y = yearly_returns(eq)
    assert y.loc[2023, "strategy"] == pytest.approx(0.0)
    assert y.loc[2024, "strategy"] == pytest.approx(0.10)
    assert y.loc[2025, "strategy"] == pytest.approx(99 / 110 - 1)
    assert (y["benchmark"] == 0).all()


def test_hold_buffer_reduces_turnover_by_retaining_held_ranks() -> None:
    d1, d2 = date(2024, 1, 31), date(2024, 2, 29)
    history = pl.DataFrame(
        {
            "as_of": [d1] * 5 + [d2] * 5,
            "symbol": ["A", "B", "C", "D", "E"] * 2,
            "in_universe": [True] * 10,
            "max_1d_move": [0.05] * 10,
            "blend_score": [100.0, 90.0, 50.0, 40.0, 30.0, 60.0, 55.0, 95.0, 92.0, 30.0],
        }
    )
    no_buf = select_picks(history, StrategyConfig(style="blend", top_n=2, start=d1, end=d2))
    buf = select_picks(
        history, StrategyConfig(style="blend", top_n=2, start=d1, end=d2, hold_buffer=2.0)
    )
    assert set(no_buf.filter(pl.col("as_of") == d2)["symbol"].to_list()) == {"C", "D"}
    assert set(buf.filter(pl.col("as_of") == d2)["symbol"].to_list()) == {"A", "B"}
    assert average_turnover(buf) < average_turnover(no_buf)


def test_random_baseline_respects_config_end_cutoff() -> None:
    history, prices = _world(informative=True, n_days=500, n_syms=25)
    mid_end = prices.index[250].date()
    sub_cfg = StrategyConfig(style="blend", top_n=5, start=date(2024, 1, 1), end=mid_end)
    res = run_backtest(history, prices, sub_cfg, baseline_draws=50)
    # Without clipping, strategy_cagr_same_arithmetic diluted return across future post-end days
    assert res.stats["strategy_cagr_same_arithmetic"] == pytest.approx(
        res.stats["gross_cagr"], abs=0.08
    )
