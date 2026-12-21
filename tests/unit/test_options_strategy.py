"""Unit tests for champion.options pricing, costs, backtesting, ML models, and API."""

from __future__ import annotations

import math
from datetime import date

import joblib
import numpy as np
import pandas as pd
from champion.api.routers.options import router as options_router
from champion.options.backtest import (
    OptionsBacktestConfig,
    _check_early_exit,
    compare_strategies,
    run_options_backtest,
)
from champion.options.costs import IndiaOptionsCosts
from champion.options.data import OPTION_FEATURES, build_options_panel_from_frames
from champion.options.model import (
    OptionsMLConfig,
    generate_latest_strategic_calls,
    save_options_artifacts,
    score_options_walk_forward,
    train_and_evaluate_options_split,
)
from champion.options.pricing import (
    STRATEGY_SPECS,
    bsm_greeks,
    bsm_price,
    build_strategy_legs,
    margin_requirement,
    portfolio_greeks,
    strike_for_delta,
)
from fastapi import FastAPI
from fastapi.testclient import TestClient


def _synthetic_options_panel(n_days: int = 420, seed: int = 11) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    dates = pd.bdate_range(date(2022, 1, 3), periods=n_days)

    # Alternate low-vol upward drift regimes and high-vol selloff regimes
    regimes = np.where((np.arange(n_days) // 45) % 2 == 0, 0, 1)
    daily_mu = np.where(regimes == 0, 0.0007, -0.0004)
    daily_sig = np.where(regimes == 0, 0.0065, 0.0145)
    rets = rng.normal(daily_mu, daily_sig)
    spot = 20000.0 * np.exp(np.cumsum(rets))
    high = spot * (1.0 + np.abs(rng.normal(0.003, 0.002, n_days)))
    low = spot * (1.0 - np.abs(rng.normal(0.003, 0.002, n_days)))
    vix_pct = np.where(regimes == 0, 12.5, 22.0) + rng.normal(0.0, 0.8, n_days)
    vix_pct = np.clip(vix_pct, 9.0, 40.0)

    spot_df = pd.DataFrame({"trade_date": dates, "high": high, "low": low, "close": spot})
    vix_df = pd.DataFrame({"trade_date": dates, "close": vix_pct})
    peer_df = pd.DataFrame({"trade_date": dates, "close": spot * 2.2})
    macro_df = pd.DataFrame(
        {
            "trade_date": dates[::20],
            "GSEC_10Y_YIELD": np.full(len(dates[::20]), 7.1),
            "USD_INR_EXCHANGE_RATE": np.linspace(82.0, 84.0, len(dates[::20])),
        }
    )
    return build_options_panel_from_frames(
        spot_df=spot_df,
        vix_df=vix_df,
        peer_df=peer_df,
        macro_df=macro_df,
        symbol="NIFTY",
        horizon_days=5,
    )


def test_bsm_put_call_parity_and_greeks() -> None:
    s, k, t, r, sigma = 24000.0, 24000.0, 14.0 / 365.0, 0.07, 0.16
    c = bsm_price(s, k, t, r, sigma, "CE")
    p = bsm_price(s, k, t, r, sigma, "PE")
    assert math.isclose(c - p, s - k * math.exp(-r * t), rel_tol=1e-6)

    gc = bsm_greeks(s, k, t, r, sigma, "CE")
    gp = bsm_greeks(s, k, t, r, sigma, "PE")
    assert 0.45 < gc["delta"] < 0.60
    assert -0.55 < gp["delta"] < -0.40
    assert math.isclose(gc["delta"] - gp["delta"], 1.0, rel_tol=1e-6)
    otm_put_k = strike_for_delta(s, t, r, sigma, -0.20, "PE", strike_step=50.0)
    assert -0.26 < bsm_greeks(s, otm_put_k, t, r, sigma, "PE")["delta"] < -0.14
    assert gc["gamma"] > 0 and gc["vega"] > 0 and gc["theta"] < 0


def test_strategy_legs_and_delta_targeting() -> None:
    spot, t, r, sigma = 25000.0, 14.0 / 365.0, 0.068, 0.15
    call_k = strike_for_delta(spot, t, r, sigma, 0.25, "CE", strike_step=50.0)
    put_k = strike_for_delta(spot, t, r, sigma, -0.25, "PE", strike_step=50.0)
    assert call_k > spot
    assert put_k < spot

    for name, spec in STRATEGY_SPECS.items():
        legs = build_strategy_legs(name, spot, t, r, sigma, strike_step=50.0, lots=2)
        assert len(legs) == len(spec.legs)
        if legs:
            greeks = portfolio_greeks(legs, spot, t, r, sigma, lot_size=75)
            assert math.isfinite(greeks["delta"])
            assert margin_requirement(name, legs, spot, lot_size=75) > 0


def test_options_costs_charge_sell_stt_and_buy_stamp() -> None:
    costs = IndiaOptionsCosts()
    buy_fee = costs.leg_fee(75, 100.0)
    sell_fee = costs.leg_fee(-75, 100.0)
    # Sell side pays 0.1% STT; buy side pays 0.003% stamp duty -> sell fee > buy fee
    assert sell_fee > buy_fee > 0


def test_panel_builder_has_features_and_unlabeled_tail() -> None:
    panel = _synthetic_options_panel(n_days=260)
    for col in OPTION_FEATURES:
        assert col in panel.columns
    assert panel.iloc[-1]["fwd_rv"] != panel.iloc[-1]["fwd_rv"]  # NaN at tail
    assert panel.iloc[-1]["fwd_ret"] != panel.iloc[-1]["fwd_ret"]
    assert panel["risk_free_rate"].between(0.02, 0.15).all()


def test_backtest_no_trade_and_cost_drag() -> None:
    panel = _synthetic_options_panel(n_days=260)
    start = panel["trade_date"].iloc[70]
    end = panel["trade_date"].iloc[-1]

    no_trade_res = run_options_backtest(
        panel,
        OptionsBacktestConfig(symbol="NIFTY", strategy="NO_TRADE", start=start, end=end),
    )
    assert math.isclose(no_trade_res.stats["total_return"], 0.0, abs_tol=1e-9)
    assert no_trade_res.stats["n_trades"] == 0

    zero_costs = IndiaOptionsCosts(
        brokerage_per_order_inr=0.0,
        stt_sell_rate=0.0,
        exchange_txn_rate=0.0,
        sebi_rate=0.0,
        stamp_duty_buy_rate=0.0,
        gst_rate=0.0,
        slippage_rate=0.0,
        min_slippage_per_unit_inr=0.0,
    )
    cfg = OptionsBacktestConfig(symbol="NIFTY", strategy="IRON_CONDOR", start=start, end=end)
    gross = run_options_backtest(panel, cfg, costs=zero_costs)
    net = run_options_backtest(panel, cfg, costs=IndiaOptionsCosts())
    assert gross.stats["n_trades"] > 10
    assert net.stats["total_fees_inr"] > 0
    assert gross.stats["total_return"] > net.stats["total_return"]

    comp = compare_strategies(panel, symbol="NIFTY", start=start, end=end)
    assert "IRON_CONDOR" in comp and "LONG_STRADDLE" in comp
    assert net.stats["collateral_cagr"] > net.stats["cagr"]
    assert (
        _check_early_exit(
            entry_mtm=-1000.0, pos_mtm=-400.0, take_profit_credit_pct=0.5, stop_loss_credit_mult=2.0
        )
        == "TAKE_PROFIT"
    )
    assert (
        _check_early_exit(
            entry_mtm=-1000.0,
            pos_mtm=-3100.0,
            take_profit_credit_pct=0.5,
            stop_loss_credit_mult=2.0,
        )
        == "STOP_LOSS"
    )


def test_walk_forward_oos_split_and_artifacts(tmp_path) -> None:
    panel = _synthetic_options_panel(n_days=420)
    cfg = OptionsMLConfig(
        hold_days=5,
        dte_days=14,
        min_train_days=140,
        rolling_train_days=240,
        refit_every_days=40,
        hgb_max_iter=25,
        hgb_min_samples_leaf=10,
        min_confidence=0.18,
    )
    scored, model, rv_metrics = score_options_walk_forward(panel, symbol="NIFTY", config=cfg)
    assert model.is_fitted
    assert "predicted_rv" in scored.columns
    assert "recommended_strategy" in scored.columns
    assert rv_metrics["rv_periods"] > 50

    cutoff = panel["trade_date"].iloc[260]
    split = train_and_evaluate_options_split(panel, symbol="NIFTY", train_end=cutoff, config=cfg)
    assert "ML_META" in split["comparison"]
    assert "IRON_CONDOR" in split["comparison"]

    signals = pd.Series(
        scored["recommended_strategy"].values,
        index=pd.to_datetime(scored["trade_date"]).dt.date,
    )
    wf_start = scored.dropna(subset=["recommended_strategy"])["trade_date"].min()
    wf_end = panel["trade_date"].max()
    wf_res = run_options_backtest(
        scored,
        OptionsBacktestConfig(symbol="NIFTY", strategy="ML_META", start=wf_start, end=wf_end),
        signals=signals,
    )
    latest_call = generate_latest_strategic_calls(model, panel, symbol="NIFTY")
    assert latest_call["symbol"] == "NIFTY"
    assert len(latest_call["legs"]) >= 2

    artifacts = save_options_artifacts(
        model,
        symbol="NIFTY",
        walk_forward_result=wf_res,
        walk_forward_rv=rv_metrics,
        latest_call=latest_call,
        split_report=split,
        out_dir=tmp_path,
    )
    for p in artifacts.values():
        assert p.exists()
    reloaded = joblib.load(artifacts["model"])
    assert reloaded.is_fitted

    # Verify FastAPI router against saved artifacts
    app = FastAPI()
    app.include_router(options_router, prefix="/api/v1")
    client = TestClient(app)
    r_strat = client.get("/api/v1/options/strategies")
    assert r_strat.status_code == 200
    assert "NIFTY" in r_strat.json()["underlyings"]

    r_ana = client.get(
        "/api/v1/options/analysis", params={"symbol": "NIFTY", "models_dir": str(tmp_path)}
    )
    assert r_ana.status_code == 200
    assert r_ana.json()["metadata"]["latest_call"]["symbol"] == "NIFTY"
