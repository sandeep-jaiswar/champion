"""Walk-forward ML volatility forecaster and strategic options call meta-model."""

from __future__ import annotations

import copy
import json
import math
import numbers
from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import joblib
import numpy as np
import pandas as pd
from scipy.stats import spearmanr
from sklearn.ensemble import (
    HistGradientBoostingClassifier,
    HistGradientBoostingRegressor,
)
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression, Ridge
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

from champion.options.backtest import (
    CANDIDATE_STRATEGIES,
    OptionsBacktestConfig,
    OptionsBacktestResult,
    build_strategy_payoff_table,
    run_options_backtest,
)
from champion.options.costs import IndiaOptionsCosts
from champion.options.data import OPTION_FEATURES, UNDERLYING_SPECS
from champion.options.pricing import (
    STRATEGY_SPECS,
    build_strategy_legs,
    margin_requirement,
    portfolio_greeks,
)

# Positive-VRP / upward-drift-aligned defined-risk income structures as default strategic menu;
# full menu (including bear call spreads, debit spreads & straddles) remains selectable via config.
CREDIT_VRP_STRATEGIES = (
    "BULL_PUT_SPREAD",
    "IRON_CONDOR",
)

ALL_ACTIVE_STRATEGIES = (
    "BULL_CALL_SPREAD",
    "BULL_PUT_SPREAD",
    "BEAR_PUT_SPREAD",
    "BEAR_CALL_SPREAD",
    "IRON_CONDOR",
    "LONG_STRADDLE",
)


@dataclass(frozen=True)
class OptionsMLConfig:
    """Hyperparameters and walk-forward protocol for ``OptionsStrategyModel``."""

    hold_days: int = 5
    dte_days: int = 21
    min_train_days: int = 252
    rolling_train_days: int = 756
    refit_every_days: int = 63  # quarterly refit
    min_confidence: float = 0.24
    min_expected_rom: float = 0.0020
    min_edge_rom: float = 0.0025  # 25 bps minimum net ROM to label an active winner
    min_predicted_vrp: float = 0.0  # require non-negative IV - pred_RV to sell options premium
    vix_spike_gate: float = 0.025  # abstain on 5-day VIX surges >= +2.5 vol points
    take_profit_credit_pct: float | None = 0.50
    stop_loss_credit_mult: float | None = 2.0
    vol_target_annual: float | None = 0.16
    active_strategies: tuple[str, ...] = CREDIT_VRP_STRATEGIES
    hgb_max_iter: int = 120
    hgb_max_depth: int = 3
    hgb_learning_rate: float = 0.04
    hgb_min_samples_leaf: int = 30
    hgb_l2_regularization: float = 10.0
    ridge_alpha: float = 120.0
    logreg_c: float = 0.15
    random_state: int = 42


def _label_best_strategies(
    payoffs: pd.DataFrame,
    *,
    strategies: tuple[str, ...],
    min_edge_rom: float = 0.0025,
    normalization_source: pd.DataFrame | None = None,
) -> pd.Series:
    """Label each row by highest risk-adjusted (z-scored) strategy ROM above ``min_edge_rom``."""
    rom_cols = [f"rom_{s}" for s in strategies]
    mat = payoffs[rom_cols].to_numpy(dtype=np.float64)
    source = normalization_source if normalization_source is not None else payoffs
    col_std = np.nanstd(source[rom_cols].to_numpy(dtype=np.float64), axis=0)
    col_std = np.where(col_std > 1e-6, col_std, 1.0)
    risk_adj = np.clip(mat, -0.35, 0.35) / col_std

    labels: list[str] = []
    for raw_row, adj_row in zip(mat, risk_adj, strict=True):
        if not np.isfinite(raw_row).any():
            labels.append("NO_TRADE")
            continue
        best_idx = int(np.nanargmax(adj_row))
        best_raw = float(raw_row[best_idx])
        labels.append(strategies[best_idx] if best_raw >= min_edge_rom else "NO_TRADE")
    return pd.Series(labels, index=payoffs.index, dtype="object")


class OptionsStrategyModel:
    """Combined realized-vol forecaster + quantile range model + strategy meta-classifier."""

    def __init__(self, config: OptionsMLConfig | None = None) -> None:
        self.config = config or OptionsMLConfig()
        self.feature_cols = list(OPTION_FEATURES)

        # Model A: Forward log-realized-volatility forecaster (HGB + Ridge)
        self.rv_hgb = HistGradientBoostingRegressor(
            max_iter=self.config.hgb_max_iter,
            max_depth=self.config.hgb_max_depth,
            learning_rate=self.config.hgb_learning_rate,
            min_samples_leaf=self.config.hgb_min_samples_leaf,
            l2_regularization=self.config.hgb_l2_regularization,
            random_state=self.config.random_state,
        )
        self.rv_ridge = Pipeline(
            [
                ("imputer", SimpleImputer(strategy="median", keep_empty_features=True)),
                ("scaler", StandardScaler()),
                ("ridge", Ridge(alpha=self.config.ridge_alpha)),
            ]
        )

        # Model B: Forward return quantile bounds (10th / 90th percentiles)
        self.q10_hgb = HistGradientBoostingRegressor(
            loss="quantile",
            quantile=0.10,
            max_iter=self.config.hgb_max_iter,
            max_depth=self.config.hgb_max_depth,
            learning_rate=self.config.hgb_learning_rate,
            min_samples_leaf=self.config.hgb_min_samples_leaf,
            l2_regularization=self.config.hgb_l2_regularization,
            random_state=self.config.random_state,
        )
        self.q90_hgb = HistGradientBoostingRegressor(
            loss="quantile",
            quantile=0.90,
            max_iter=self.config.hgb_max_iter,
            max_depth=self.config.hgb_max_depth,
            learning_rate=self.config.hgb_learning_rate,
            min_samples_leaf=self.config.hgb_min_samples_leaf,
            l2_regularization=self.config.hgb_l2_regularization,
            random_state=self.config.random_state,
        )

        # Model C: Multi-class strategic payoff meta-classifier
        self.cls_hgb = HistGradientBoostingClassifier(
            max_iter=self.config.hgb_max_iter,
            max_depth=self.config.hgb_max_depth,
            learning_rate=self.config.hgb_learning_rate,
            min_samples_leaf=self.config.hgb_min_samples_leaf,
            l2_regularization=self.config.hgb_l2_regularization,
            random_state=self.config.random_state,
        )
        self.cls_logreg = Pipeline(
            [
                ("imputer", SimpleImputer(strategy="median", keep_empty_features=True)),
                ("scaler", StandardScaler()),
                (
                    "logreg",
                    LogisticRegression(
                        C=self.config.logreg_c,
                        max_iter=400,
                        random_state=self.config.random_state,
                    ),
                ),
            ]
        )
        self.classes_: list[str] = []
        # Model D: Direct expected-ROM regressors per strategy (eliminates lottery bias)
        self.rom_models: dict[str, Pipeline] = {}
        self.is_fitted = False

    def _extract_X(self, df: pd.DataFrame) -> np.ndarray:
        work = df.copy()
        for col in self.feature_cols:
            if col not in work.columns:
                work[col] = np.nan
        return work[self.feature_cols].to_numpy(dtype=np.float64)

    def fit(self, train_df: pd.DataFrame) -> OptionsStrategyModel:
        clean = train_df.dropna(subset=["fwd_rv", "fwd_ret", "best_strategy"]).copy()
        clean = clean[clean["fwd_rv"] > 1e-4]
        if len(clean) < 80:
            raise ValueError(
                f"Insufficient labeled rows ({len(clean)}) to train OptionsStrategyModel"
            )

        X = self._extract_X(clean)
        y_log_rv = np.log(clean["fwd_rv"].to_numpy(dtype=np.float64))
        y_ret = clean["fwd_ret"].to_numpy(dtype=np.float64)
        y_strat = clean["best_strategy"].astype(str).to_numpy()
        if len(np.unique(y_strat)) < 2:
            raise ValueError("Need at least 2 strategy classes to train meta-classifier")

        # Fit a complete replacement bundle before touching the active model.
        rv_hgb, rv_ridge = copy.deepcopy(self.rv_hgb), copy.deepcopy(self.rv_ridge)
        q10_hgb, q90_hgb = copy.deepcopy(self.q10_hgb), copy.deepcopy(self.q90_hgb)
        cls_hgb, cls_logreg = copy.deepcopy(self.cls_hgb), copy.deepcopy(self.cls_logreg)
        rv_hgb.fit(X, y_log_rv)
        rv_ridge.fit(X, y_log_rv)
        q10_hgb.fit(X, y_ret)
        q90_hgb.fit(X, y_ret)
        cls_hgb.fit(X, y_strat)
        cls_logreg.fit(X, y_strat)

        rom_models: dict[str, Pipeline] = {}
        for strat in self.config.active_strategies:
            col = f"rom_{strat}"
            if col not in clean.columns:
                continue
            valid = clean[col].notna()
            if valid.sum() < 50:
                continue
            y_rom = np.clip(clean.loc[valid, col].to_numpy(dtype=np.float64), -0.35, 0.35)
            pipe = Pipeline(
                [
                    ("imputer", SimpleImputer(strategy="median", keep_empty_features=True)),
                    ("scaler", StandardScaler()),
                    ("ridge", Ridge(alpha=self.config.ridge_alpha)),
                ]
            )
            pipe.fit(X[valid.to_numpy()], y_rom)
            rom_models[strat] = pipe

        self.rv_hgb, self.rv_ridge = rv_hgb, rv_ridge
        self.q10_hgb, self.q90_hgb = q10_hgb, q90_hgb
        self.cls_hgb, self.cls_logreg = cls_hgb, cls_logreg
        self.classes_ = [str(c) for c in cls_hgb.classes_]
        self.rom_models = rom_models
        self.is_fitted = True
        return self

    def predict_frame(self, df: pd.DataFrame) -> pd.DataFrame:
        """Predict volatility, expected move quantiles, and recommended strategic call."""
        if not self.is_fitted:
            raise RuntimeError("OptionsStrategyModel must be fitted before prediction")
        if df.empty:
            return pd.DataFrame()

        X = self._extract_X(df)
        pred_log_rv = 0.60 * self.rv_hgb.predict(X) + 0.40 * self.rv_ridge.predict(X)
        pred_rv = np.exp(np.clip(pred_log_rv, math.log(0.03), math.log(1.50)))
        pred_vrp = df["iv_proxy"].to_numpy(dtype=np.float64) - pred_rv
        q10 = self.q10_hgb.predict(X)
        q90 = self.q90_hgb.predict(X)

        p_hgb = self.cls_hgb.predict_proba(X)
        p_lr = self.cls_logreg.predict_proba(X)
        # Align LogisticRegression columns in case class order differs
        lr_idx = {str(c): i for i, c in enumerate(self.cls_logreg.classes_)}
        p_lr_aligned = np.column_stack([p_lr[:, lr_idx[c]] for c in self.classes_])
        probs = 0.60 * p_hgb + 0.40 * p_lr_aligned

        active_indices = [i for i, c in enumerate(self.classes_) if c != "NO_TRADE"]
        # Predict expected net ROM per active strategy (eliminates high-variance bias)
        expected_rom: dict[str, np.ndarray] = {
            strat: pipe.predict(X) for strat, pipe in self.rom_models.items()
        }

        vix_chg_5d = (
            df["vix_chg_5d"].to_numpy(dtype=np.float64)
            if "vix_chg_5d" in df.columns
            else np.zeros(len(df), dtype=np.float64)
        )

        rec_strats: list[str] = []
        rec_confs: list[float] = []
        for row_idx, row_p in enumerate(probs):
            if not active_indices:
                rec_strats.append("NO_TRADE")
                rec_confs.append(1.0)
                continue
            vix_jump = float(vix_chg_5d[row_idx]) if np.isfinite(vix_chg_5d[row_idx]) else 0.0
            vrp_val = float(pred_vrp[row_idx]) if np.isfinite(pred_vrp[row_idx]) else 0.0
            if vix_jump >= self.config.vix_spike_gate or vrp_val < self.config.min_predicted_vrp:
                rec_strats.append("NO_TRADE")
                rec_confs.append(
                    float(row_p[self.classes_.index("NO_TRADE")])
                    if "NO_TRADE" in self.classes_
                    else 0.75
                )
                continue
            if expected_rom:
                # Score blends expected ROM with meta-classifier confidence
                best_name = max(
                    expected_rom,
                    key=lambda s: float(expected_rom[s][row_idx])
                    + 0.02 * (float(row_p[self.classes_.index(s)]) if s in self.classes_ else 0.0),
                )
                best_edge = float(expected_rom[best_name][row_idx])
                best_p = (
                    float(row_p[self.classes_.index(best_name)])
                    if best_name in self.classes_
                    else 0.0
                )
                if best_edge < self.config.min_expected_rom:
                    rec_strats.append("NO_TRADE")
                    rec_confs.append(
                        float(row_p[self.classes_.index("NO_TRADE")])
                        if "NO_TRADE" in self.classes_
                        else max(0.0, 1.0 - best_p)
                    )
                else:
                    rec_strats.append(best_name)
                    rec_confs.append(best_p)
            else:
                best_active_i = max(active_indices, key=lambda i: row_p[i])
                best_p = float(row_p[best_active_i])
                best_name = self.classes_[best_active_i]
                if best_p < self.config.min_confidence:
                    rec_strats.append("NO_TRADE")
                    rec_confs.append(
                        float(row_p[self.classes_.index("NO_TRADE")])
                        if "NO_TRADE" in self.classes_
                        else 1.0 - best_p
                    )
                else:
                    rec_strats.append(best_name)
                    rec_confs.append(best_p)

        out = pd.DataFrame(
            {
                "trade_date": df["trade_date"].values,
                "predicted_rv": pred_rv,
                "predicted_vrp": df["iv_proxy"].to_numpy(dtype=np.float64) - pred_rv,
                "q10_ret": q10,
                "q90_ret": q90,
                "recommended_strategy": rec_strats,
                "confidence": rec_confs,
            },
            index=df.index,
        )
        for i, cls_name in enumerate(self.classes_):
            out[f"prob_{cls_name}"] = probs[:, i]
        return out

    def feature_importances(self) -> pd.DataFrame:
        """Return Ridge + LogisticRegression standardized coefficient magnitudes."""
        if not self.is_fitted:
            return pd.DataFrame(
                columns=["feature", "rv_importance", "strategy_importance", "combined"]
            )
        ridge_coef = np.abs(np.asarray(self.rv_ridge.named_steps["ridge"].coef_, dtype=float))
        ridge_norm = ridge_coef / (ridge_coef.sum() + 1e-12)
        lr_coef = np.mean(
            np.abs(np.asarray(self.cls_logreg.named_steps["logreg"].coef_, dtype=float)), axis=0
        )
        lr_norm = lr_coef / (lr_coef.sum() + 1e-12)
        combined = 0.50 * ridge_norm + 0.50 * lr_norm
        return (
            pd.DataFrame(
                {
                    "feature": self.feature_cols,
                    "rv_importance": ridge_norm,
                    "strategy_importance": lr_norm,
                    "combined": combined,
                }
            )
            .sort_values("combined", ascending=False)
            .reset_index(drop=True)
        )


def prepare_labeled_options_panel(
    panel: pd.DataFrame,
    *,
    symbol: str,
    config: OptionsMLConfig | None = None,
    costs: IndiaOptionsCosts | None = None,
) -> pd.DataFrame:
    """Attach net-of-cost strategy payoff labels (``best_strategy``) to market panel."""
    cfg = config or OptionsMLConfig()
    costs = costs or IndiaOptionsCosts()
    work = panel.sort_values("trade_date").reset_index(drop=True).copy()
    payoffs = build_strategy_payoff_table(
        work,
        symbol=symbol,
        hold_days=cfg.hold_days,
        dte_days=cfg.dte_days,
        costs=costs,
        strategies=cfg.active_strategies,
        take_profit_credit_pct=cfg.take_profit_credit_pct,
        stop_loss_credit_mult=cfg.stop_loss_credit_mult,
        vol_target_annual=cfg.vol_target_annual,
    )
    payoffs["best_strategy"] = _label_best_strategies(
        payoffs,
        strategies=cfg.active_strategies,
        min_edge_rom=cfg.min_edge_rom,
    )
    merged = work.merge(
        payoffs.drop(columns=["signal_idx", "entry_date"]),
        on="trade_date",
        how="left",
    )
    return merged


def _rv_forecast_metrics(df: pd.DataFrame) -> dict[str, float]:
    sub = df.dropna(subset=["predicted_rv", "fwd_rv"])
    if len(sub) < 5:
        return {"rv_mae": 0.0, "rv_spearman": 0.0, "rv_periods": 0.0}
    mae = float(np.mean(np.abs(sub["predicted_rv"] - sub["fwd_rv"])))
    corr, _ = spearmanr(sub["predicted_rv"], sub["fwd_rv"])
    return {
        "rv_mae": mae,
        "rv_spearman": float(corr) if np.isfinite(corr) else 0.0,
        "rv_periods": float(len(sub)),
    }


def score_options_walk_forward(
    panel: pd.DataFrame,
    *,
    symbol: str = "NIFTY",
    config: OptionsMLConfig | None = None,
    costs: IndiaOptionsCosts | None = None,
    labeled_panel: pd.DataFrame | None = None,
) -> tuple[pd.DataFrame, OptionsStrategyModel, dict[str, float]]:
    """Leak-free walk-forward scoring purged through each target's realization date."""
    cfg = config or OptionsMLConfig()
    labeled = (
        labeled_panel.copy()
        if labeled_panel is not None
        else prepare_labeled_options_panel(panel, symbol=symbol, config=cfg, costs=costs)
    )
    valid_mask = labeled["iv_proxy"].notna() & labeled["rv_60d"].notna()
    first_valid_idx = int(valid_mask.idxmax()) if valid_mask.any() else 0
    labeled = labeled.iloc[first_valid_idx:].reset_index(drop=True)

    if len(labeled) <= cfg.min_train_days + cfg.hold_days + 5:
        raise ValueError(
            f"Need > {cfg.min_train_days + cfg.hold_days + 5} rows for walk-forward, got {len(labeled)}"
        )

    labeled["exit_date_dt"] = pd.to_datetime(labeled["exit_date"], errors="coerce")
    preds_parts: list[pd.DataFrame] = []
    model: OptionsStrategyModel | None = None

    for start_pred in range(cfg.min_train_days, len(labeled), cfg.refit_every_days):
        end_pred = min(start_pred + cfg.refit_every_days, len(labeled))
        prediction_date = pd.Timestamp(labeled.iloc[start_pred]["trade_date"])
        eligible = labeled[labeled["exit_date_dt"] < prediction_date]
        train_slice = eligible.tail(cfg.rolling_train_days).copy()
        train_slice = train_slice.dropna(subset=["fwd_rv", "fwd_ret"])
        if len(train_slice) >= 80:
            train_slice["best_strategy"] = _label_best_strategies(
                train_slice,
                strategies=cfg.active_strategies,
                min_edge_rom=cfg.min_edge_rom,
                normalization_source=train_slice,
            )
            if train_slice["best_strategy"].nunique() >= 2:
                model = OptionsStrategyModel(cfg).fit(train_slice)

        if model is None or not model.is_fitted:
            continue

        preds_parts.append(model.predict_frame(labeled.iloc[start_pred:end_pred]))

    if not preds_parts or model is None:
        raise RuntimeError("Options walk-forward scoring produced no valid predictions")

    pred_all = pd.concat(preds_parts, axis=0)
    scored = labeled.merge(pred_all, on="trade_date", how="left")
    rv_metrics = _rv_forecast_metrics(scored)

    # Fit final production model on latest rolling window of labeled dates
    prod_labeled = labeled[labeled["exit_date_dt"] < pd.Timestamp(labeled.iloc[-1]["trade_date"])]
    prod_labeled = (
        prod_labeled.dropna(subset=["fwd_rv", "fwd_ret"]).tail(cfg.rolling_train_days).copy()
    )
    prod_labeled["best_strategy"] = _label_best_strategies(
        prod_labeled,
        strategies=cfg.active_strategies,
        min_edge_rom=cfg.min_edge_rom,
        normalization_source=prod_labeled,
    )
    final_model = OptionsStrategyModel(cfg).fit(prod_labeled)
    return scored, final_model, rv_metrics


def train_and_evaluate_options_split(
    panel: pd.DataFrame,
    *,
    symbol: str = "NIFTY",
    train_end: date = date(2021, 12, 31),
    config: OptionsMLConfig | None = None,
    costs: IndiaOptionsCosts | None = None,
    labeled_panel: pd.DataFrame | None = None,
) -> dict[str, Any]:
    """Strict OOS split comparing ``ML_META`` against fixed option payoff strategies."""
    cfg = config or OptionsMLConfig()
    costs = costs or IndiaOptionsCosts()
    labeled = (
        labeled_panel.copy()
        if labeled_panel is not None
        else prepare_labeled_options_panel(panel, symbol=symbol, config=cfg, costs=costs)
    )
    labeled["trade_date_dt"] = pd.to_datetime(labeled["trade_date"]).dt.date

    labeled["exit_date_dt"] = pd.to_datetime(labeled["exit_date"], errors="coerce")
    train_pool = labeled[labeled["trade_date_dt"] <= train_end].dropna(subset=["fwd_rv", "fwd_ret"])
    train_pool = train_pool[train_pool["exit_date_dt"].dt.date <= train_end]
    if len(train_pool) <= 80:
        raise ValueError(f"Insufficient training rows before {train_end}: {len(train_pool)}")
    train_df = train_pool.copy()
    train_df["best_strategy"] = _label_best_strategies(
        train_df,
        strategies=cfg.active_strategies,
        min_edge_rom=cfg.min_edge_rom,
        normalization_source=train_df,
    )

    oos_df = labeled[labeled["trade_date_dt"] > train_end].copy()
    if len(oos_df) < cfg.hold_days + 10:
        raise ValueError(f"Insufficient OOS rows after {train_end}: {len(oos_df)}")

    split_model = OptionsStrategyModel(cfg).fit(train_df)
    oos_preds = split_model.predict_frame(oos_df)
    oos_merged = oos_df.merge(oos_preds, on="trade_date", how="left")
    oos_rv = _rv_forecast_metrics(oos_merged)

    oos_start = oos_df["trade_date_dt"].min()
    oos_end = oos_df["trade_date_dt"].max()
    signals = pd.Series(
        oos_preds["recommended_strategy"].values,
        index=pd.to_datetime(oos_preds["trade_date"]).dt.date,
    )

    ml_cfg = OptionsBacktestConfig(
        symbol=symbol,
        strategy="ML_META",
        start=oos_start,
        end=oos_end,
        hold_days=cfg.hold_days,
        dte_days=cfg.dte_days,
        take_profit_credit_pct=cfg.take_profit_credit_pct,
        stop_loss_credit_mult=cfg.stop_loss_credit_mult,
        vol_target_annual=cfg.vol_target_annual,
    )
    ml_res = run_options_backtest(oos_df, ml_cfg, signals=signals, costs=costs)

    comparison: dict[str, dict[str, float]] = {"ML_META": ml_res.stats}
    for strat in CANDIDATE_STRATEGIES:
        s_cfg = OptionsBacktestConfig(
            symbol=symbol,
            strategy=strat,
            start=oos_start,
            end=oos_end,
            hold_days=cfg.hold_days,
            dte_days=cfg.dte_days,
            take_profit_credit_pct=cfg.take_profit_credit_pct,
            stop_loss_credit_mult=cfg.stop_loss_credit_mult,
            vol_target_annual=cfg.vol_target_annual,
        )
        comparison[strat] = run_options_backtest(oos_df, s_cfg, costs=costs).stats

    return {
        "split_model": split_model,
        "train_dates": (str(train_df["trade_date_dt"].min()), str(train_df["trade_date_dt"].max())),
        "train_rows": int(len(train_df)),
        "oos_dates": (str(oos_start), str(oos_end)),
        "oos_rv_metrics": oos_rv,
        "ml_result": ml_res,
        "comparison": comparison,
    }


def generate_latest_strategic_calls(
    model: OptionsStrategyModel,
    panel: pd.DataFrame,
    *,
    symbol: str = "NIFTY",
    capital: float = 2_000_000.0,
    risk_budget_pct: float = 0.15,
    costs: IndiaOptionsCosts | None = None,
) -> dict[str, Any]:
    """Build today's actionable strategic options call with concrete strikes and Greeks."""
    costs = costs or IndiaOptionsCosts()
    spec = UNDERLYING_SPECS[symbol.upper()]
    latest_row = panel.sort_values("trade_date").iloc[[-1]].copy()
    pred = model.predict_frame(latest_row).iloc[0]

    spot = float(latest_row.iloc[0]["spot"])
    iv_now = float(latest_row.iloc[0]["iv_proxy"])
    vix_now = float(latest_row.iloc[0]["vix"])
    rv_20d = float(latest_row.iloc[0]["rv_20d"])
    r_now = float(latest_row.iloc[0].get("risk_free_rate", 0.065) or 0.065)
    strat = str(pred["recommended_strategy"])
    dte_days = model.config.dte_days
    t_exp = dte_days / 365.0

    # Always show top-ranked active strategy legs even if primary call is NO_TRADE
    prob_map = {c: float(pred[f"prob_{c}"]) for c in model.classes_ if f"prob_{c}" in pred}
    best_active = max(
        (c for c in prob_map if c != "NO_TRADE"),
        key=lambda c: prob_map[c],
        default="IRON_CONDOR",
    )
    display_strat = strat if strat != "NO_TRADE" else best_active

    unit_legs = build_strategy_legs(
        display_strat,
        spot,
        t_exp,
        r_now,
        iv_now,
        strike_step=spec.strike_step,
        lots=1,
    )
    unit_margin = margin_requirement(display_strat, unit_legs, spot, lot_size=spec.lot_size)
    lots = int((capital * risk_budget_pct) // unit_margin) if unit_margin > 0 else 0
    display_lots = max(lots, 1)
    legs = build_strategy_legs(
        display_strat,
        spot,
        t_exp,
        r_now,
        iv_now,
        strike_step=spec.strike_step,
        lots=display_lots,
    )
    margin = unit_margin * lots
    greeks = portfolio_greeks(legs, spot, t_exp, r_now, iv_now, lot_size=spec.lot_size)
    est_cost = costs.legs_fee(legs, lot_size=spec.lot_size, is_exit=False) if lots > 0 else 0.0

    return {
        "symbol": symbol.upper(),
        "as_of": str(latest_row.iloc[0]["trade_date"]),
        "spot": spot,
        "india_vix_pct": vix_now * 100.0,
        "iv_proxy_pct": iv_now * 100.0,
        "rv_20d_pct": rv_20d * 100.0,
        "predicted_rv_pct": float(pred["predicted_rv"]) * 100.0,
        "predicted_vrp_pct": float(pred["predicted_vrp"]) * 100.0,
        "expected_move_q10_pct": float(pred["q10_ret"]) * 100.0,
        "expected_move_q90_pct": float(pred["q90_ret"]) * 100.0,
        "risk_free_rate_pct": r_now * 100.0,
        "recommended_strategy": strat,
        "fallback_active_strategy": best_active,
        "strategy_direction": STRATEGY_SPECS[strat].direction,
        "strategy_vol_bias": STRATEGY_SPECS[strat].vol_bias,
        "strategy_description": STRATEGY_SPECS[strat].description,
        "confidence": float(pred["confidence"]),
        "strategy_probabilities": prob_map,
        "dte_days": dte_days,
        "hold_days": model.config.hold_days,
        "lot_size": spec.lot_size,
        "recommended_lots": lots if strat != "NO_TRADE" else 0,
        "estimated_margin_inr": margin,
        "estimated_entry_cost_inr": est_cost,
        "net_greeks": greeks,
        "legs": [
            {
                "option_type": leg.option_type,
                "strike": leg.strike,
                "qty_lots": leg.qty,
                "target_delta": leg.target_delta,
                "theoretical_price": round(leg.entry_price, 2),
                "delta": round(leg.delta, 4),
                "theta": round(leg.theta, 4),
                "vega": round(leg.vega, 4),
            }
            for leg in legs
        ],
    }


def save_options_artifacts(
    model: OptionsStrategyModel,
    *,
    symbol: str,
    walk_forward_result: OptionsBacktestResult,
    walk_forward_rv: dict[str, float],
    latest_call: dict[str, Any],
    split_report: dict[str, Any] | None = None,
    out_dir: Path = Path("data/models"),
) -> dict[str, Path]:
    """Persist trained options model bundle, metadata JSON, equity curve, and latest call."""
    out_dir.mkdir(parents=True, exist_ok=True)
    slug = symbol.lower()
    model_path = out_dir / f"options_{slug}_model.joblib"
    meta_path = out_dir / f"options_{slug}_metadata.json"
    equity_path = out_dir / f"options_{slug}_backtest_equity.csv"
    fi_path = out_dir / f"options_{slug}_feature_importance.csv"

    joblib.dump(model, model_path)
    fi_df = model.feature_importances()
    fi_df.to_csv(fi_path, index=False)

    eq_out = walk_forward_result.equity.reset_index()
    eq_out["trade_date"] = pd.to_datetime(eq_out["trade_date"]).dt.strftime("%Y-%m-%d")
    eq_out.to_csv(equity_path, index=False)

    metadata: dict[str, Any] = {
        "model_name": "OptionsStrategyModel",
        "symbol": symbol.upper(),
        "trained_at_utc": datetime.now(UTC).isoformat(),
        "config": asdict(model.config),
        "features": model.feature_cols,
        "walk_forward_rv_metrics": walk_forward_rv,
        "walk_forward_stats": walk_forward_result.stats,
        "top_features": fi_df.head(12).to_dict(orient="records"),
        "latest_call": latest_call,
        "recent_trades": walk_forward_result.trades.tail(15).to_dict(orient="records")
        if not walk_forward_result.trades.empty
        else [],
        "notes": walk_forward_result.notes,
    }
    if split_report is not None:
        metadata["oos_split"] = {
            "train_dates": split_report["train_dates"],
            "train_rows": split_report["train_rows"],
            "oos_dates": split_report["oos_dates"],
            "oos_rv_metrics": split_report["oos_rv_metrics"],
            "comparison": {
                k: {
                    m: float(v)
                    for m, v in st.items()
                    if m
                    in (
                        "cagr",
                        "collateral_cagr",
                        "sharpe",
                        "collateral_sharpe",
                        "sortino",
                        "max_drawdown",
                        "win_rate",
                        "profit_factor",
                        "take_profit_rate",
                        "stop_loss_rate",
                        "n_trades",
                        "excess_cagr",
                    )
                }
                for k, st in split_report["comparison"].items()
            },
        }

    def json_safe(value: Any) -> Any:
        if isinstance(value, dict):
            return {str(k): json_safe(v) for k, v in value.items()}
        if isinstance(value, list):
            return [json_safe(v) for v in value]
        if isinstance(value, numbers.Real) and not math.isfinite(float(value)):
            return None
        return value

    meta_path.write_text(
        json.dumps(json_safe(metadata), indent=2, default=str, allow_nan=False),
        encoding="utf-8",
    )
    return {
        "model": model_path,
        "metadata": meta_path,
        "equity": equity_path,
        "feature_importance": fi_path,
    }
