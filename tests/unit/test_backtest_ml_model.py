from datetime import date

import joblib
import numpy as np
import polars as pl
from champion.backtest.engine import StrategyConfig, run_backtest
from champion.backtest.ml_model import (
    ENGINEERED_FEATURES,
    MLModelConfig,
    attach_forward_targets,
    prepare_cross_sectional_features,
    save_model_artifacts,
    score_walk_forward,
    train_and_evaluate_split,
)

from ._backtest_world import _world


def _ml_world(informative: bool, seed: int = 1, n_days: int = 860, n_syms: int = 35):
    history, prices = _world(informative=informative, seed=seed, n_days=n_days, n_syms=n_syms)
    rng = np.random.default_rng(seed + 10)
    noise = rng.normal(0, 0.05, history.height)
    sig = history["blend_score"].to_numpy() / float(n_syms)
    return (
        history.with_columns(
            pl.Series("ret_1m", sig * 0.2 + noise),
            pl.Series("ret_3m", sig * 0.4 + noise),
            pl.Series("ret_6m", sig * 0.6 + noise),
            pl.Series("ret_12m", sig * 0.8 + noise),
            pl.Series("mom_12_1", sig * 0.7 + noise),
            pl.Series("roe_ttm", sig * 25.0),
            pl.Series("earnings_yield", sig * 0.08),
            pl.Series("operating_margin", sig * 20.0),
            pl.Series("market_cap_cr", np.full(history.height, 5000.0)),
        ),
        prices,
    )


def test_cross_sectional_features_are_rank_normalized_per_date() -> None:
    history, _ = _ml_world(informative=True)
    feats = prepare_cross_sectional_features(history)
    assert not feats.empty
    for col in ENGINEERED_FEATURES:
        assert col in feats.columns
        assert feats[col].isna().sum() == 0
        assert feats[col].min() >= -0.51 and feats[col].max() <= 0.51


def test_forward_targets_leave_final_date_unlabeled() -> None:
    history, prices = _ml_world(informative=True)
    feats = prepare_cross_sectional_features(history)
    labeled = attach_forward_targets(feats, prices)
    last_date = labeled["as_of"].max()
    assert labeled[labeled["as_of"] == last_date]["fwd_ret"].isna().all()
    earlier = labeled[labeled["as_of"] < last_date]
    assert earlier["fwd_rank"].notna().mean() > 0.9


def test_walk_forward_ml_alpha_beats_universe_on_informative_signal(tmp_path) -> None:
    history, prices = _ml_world(informative=True)
    cfg = MLModelConfig(
        min_train_months=10,
        rolling_train_months=24,
        refit_every_months=4,
        hgb_max_iter=30,
        et_n_estimators=30,
        hgb_min_samples_leaf=10,
        et_min_samples_leaf=10,
    )
    scored, model, ic = score_walk_forward(history, prices, config=cfg)
    assert "ml_alpha_score" in scored.columns
    assert ic["mean_rank_ic"] > 0.1

    bt_cfg = StrategyConfig(
        style="ml_alpha",
        top_n=6,
        start=date(2024, 6, 1),
        end=prices.index[-1].date(),
        initial_capital=5_000_000,
    )
    res = run_backtest(scored, prices, bt_cfg, baseline_draws=50)
    assert res.stats["cagr"] > res.stats["benchmark_cagr"]

    artifacts = save_model_artifacts(
        model,
        history_scored=scored,
        walk_forward_result=res,
        walk_forward_ic=ic,
        out_dir=tmp_path,
    )
    for path in artifacts.values():
        assert path.exists()
    reloaded = joblib.load(artifacts["model"])
    assert reloaded.is_fitted


def test_train_and_evaluate_split_runs_oos_comparison() -> None:
    history, prices = _ml_world(informative=True, n_days=900)
    dates = sorted(history["as_of"].unique().to_list())
    cutoff = dates[len(dates) // 2]
    cfg = MLModelConfig(
        min_train_months=8,
        hgb_max_iter=30,
        et_n_estimators=30,
        hgb_min_samples_leaf=10,
        et_min_samples_leaf=10,
    )
    report = train_and_evaluate_split(history, prices, train_end=cutoff, top_n=5, config=cfg)
    assert set(report["comparison"]) == {"ml_alpha", "blend", "quality", "value", "momentum"}
    assert report["oos_ic"]["mean_rank_ic"] > 0.1
    assert report["ml_result"] is not None
    assert report["split_model"].has_classifier is True
    fi = report["split_model"].feature_importances()
    assert "logreg_coef" in fi.columns
