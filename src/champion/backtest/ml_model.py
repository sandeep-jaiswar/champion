"""Point-in-time cross-sectional ML alpha ranking model for Champion backtests.

Builds regime-invariant, cross-sectionally rank-normalized features from the
leak-free factor history panel, trains a regularized ensemble (HistGradientBoosting
+ ExtraTrees + Ridge) with strict purge gaps, and integrates directly with the
``bt`` + ``IndiaDeliveryCosts`` portfolio engine.
"""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import joblib
import numpy as np
import pandas as pd
import polars as pl
from scipy.stats import norm, spearmanr
from sklearn.ensemble import (
    ExtraTreesRegressor,
    HistGradientBoostingClassifier,
    HistGradientBoostingRegressor,
)
from sklearn.linear_model import LogisticRegression, Ridge

from champion.backtest.engine import StrategyConfig, run_backtest, to_effective_dates

BASE_FACTOR_FEATURES = [
    "ret_1m",
    "ret_3m",
    "ret_6m",
    "ret_12m",
    "mom_12_1",
    "mom_sharpe_6m",
    "mom_sharpe_12_1",
    "ret_pos_pct_6m",
    "dist_52w_high",
    "dist_sma_200",
    "volatility_1y",
    "downside_vol_1y",
    "vol_ratio_20_252",
    "max_ret_20d",
    "max_drawdown_1y",
    "above_sma_200",
    "avg_value_20d",
    "amihud_illiq_20d",
    "intraday_clv_20d",
    "hl_range_20d",
    "avg_trade_size_20d",
    "market_cap_cr",
    "roe_ttm",
    "operating_margin",
    "net_margin",
    "net_margin_chg_yoy",
    "revenue_yoy",
    "profit_yoy",
    "eps_yoy",
    "operating_leverage",
    "debt_to_equity",
    "earnings_yield",
    "pb",
    "promoter_pct",
    "promoter_chg_qoq",
    "deals_90d",
    "quality_score",
    "momentum_score",
]

ENGINEERED_FEATURES = [
    *BASE_FACTOR_FEATURES,
    "has_fundamentals",
    "quality_x_mom",
    "smooth_mom",
]

ENSEMBLE_WEIGHTS = {
    "reg_weight": 0.55,
    "cls_weight": 0.45,
    "hgb_reg": 0.45,
    "extra_trees": 0.35,
    "ridge": 0.20,
    "hgb_cls": 0.65,
    "logreg_cls": 0.35,
}


@dataclass(frozen=True)
class MLModelConfig:
    """Hyperparameters and evaluation protocol for MLAlphaRanker."""

    min_train_months: int = 24
    rolling_train_months: int = 60
    refit_every_months: int = 6
    hgb_max_iter: int = 180
    hgb_max_depth: int = 4
    hgb_learning_rate: float = 0.035
    hgb_min_samples_leaf: int = 50
    hgb_l2_regularization: float = 5.0
    hgb_max_features: float = 0.55
    et_n_estimators: int = 180
    et_max_depth: int = 7
    et_min_samples_leaf: int = 35
    et_max_features: float = 0.35
    ridge_alpha: float = 400.0
    cls_hgb_max_iter: int = 150
    logreg_c: float = 0.05
    top_quantile: float = 0.80
    random_state: int = 42


def prepare_cross_sectional_features(
    history: pl.DataFrame,
    *,
    exclude_suspect_prices: bool = True,
) -> pd.DataFrame:
    """Build cross-sectionally rank-normalized features per ``as_of`` date.

    Each numeric feature is converted to a centered cross-sectional percentile
    rank in ``[-0.5, 0.5]`` within its ``as_of`` eligible pool, with missing values
    mapped to ``0.0`` (neutral median) and an explicit ``has_fundamentals`` flag.
    """
    pool = history.filter(pl.col("in_universe"))
    if exclude_suspect_prices and "max_1d_move" in pool.columns:
        pool = pool.filter(pl.col("max_1d_move").is_null() | (pl.col("max_1d_move") <= 0.5))

    keep_cols = ["as_of", "symbol"] + [c for c in BASE_FACTOR_FEATURES if c in pool.columns]
    pdf = pool.select(keep_cols).to_pandas()
    if pdf.empty:
        return pd.DataFrame(columns=["as_of", "symbol", *ENGINEERED_FEATURES])
    pdf["as_of"] = pd.to_datetime(pdf["as_of"]).dt.date

    # Ensure every expected base column exists
    for col in BASE_FACTOR_FEATURES:
        if col not in pdf.columns:
            pdf[col] = np.nan

    if "above_sma_200" in pdf.columns:
        pdf["above_sma_200"] = pdf["above_sma_200"].astype("float64")

    has_fund = pdf[["roe_ttm", "earnings_yield", "operating_margin"]].notna().any(axis=1)
    pdf["has_fundamentals"] = has_fund.astype(float) - 0.5

    # Cross-sectional rank normalization per rebalance date (zero look-ahead)
    ranked_frames: list[pd.DataFrame] = []
    for _, grp in pdf.groupby("as_of", sort=True):
        work = grp.copy()
        for col in BASE_FACTOR_FEATURES:
            if col == "above_sma_200":
                work[col] = work[col].fillna(0.5) - 0.5
                continue
            vals = pd.to_numeric(work[col], errors="coerce")
            if vals.notna().sum() >= 3:
                ranked = vals.rank(pct=True, method="average") - 0.5
                work[col] = ranked.fillna(0.0)
            else:
                work[col] = 0.0
        ranked_frames.append(work)

    out = pd.concat(ranked_frames, axis=0).sort_values(["as_of", "symbol"]).reset_index(drop=True)
    out["quality_x_mom"] = np.clip(
        0.5 * out["quality_score"] + 0.5 * out["momentum_score"], -0.5, 0.5
    )
    out["smooth_mom"] = np.clip(0.5 * out["mom_sharpe_12_1"] - 0.5 * out["max_ret_20d"], -0.5, 0.5)
    return out[["as_of", "symbol", *ENGINEERED_FEATURES]]


def attach_forward_targets(
    features_df: pd.DataFrame,
    adjusted_prices: pd.DataFrame,
    *,
    top_quantile: float = 0.80,
) -> pd.DataFrame:
    """Attach next-rebalance split-adjusted forward returns and cross-sectional targets.

    Uses the exact same next-trading-day fill convention as ``engine.py``:
    a signal at ``as_of[k]`` buys at ``effective[as_of[k]]`` close and exits at
    ``effective[as_of[k+1]]`` close.
    """
    if features_df.empty:
        out = features_df.copy()
        for col in ("fwd_ret", "fwd_excess_ret", "fwd_rank", "fwd_norm", "fwd_top20"):
            out[col] = np.nan
        return out

    trade_dates = [d.date() for d in adjusted_prices.index]
    as_ofs = sorted(features_df["as_of"].unique())
    effective = to_effective_dates(as_ofs, trade_dates)

    prices = adjusted_prices.ffill(limit=30)
    cols = set(prices.columns)

    rows: list[pd.DataFrame] = []
    for k in range(len(as_ofs)):
        d_cur = as_ofs[k]
        sub = features_df[features_df["as_of"] == d_cur].copy()
        if k + 1 >= len(as_ofs) or d_cur not in effective or as_ofs[k + 1] not in effective:
            for col in ("fwd_ret", "fwd_excess_ret", "fwd_rank", "fwd_norm", "fwd_top20"):
                sub[col] = np.nan
            rows.append(sub)
            continue

        t0 = pd.Timestamp(effective[d_cur])
        t1 = pd.Timestamp(effective[as_ofs[k + 1]])
        p0_row = prices.loc[t0]
        p1_row = prices.loc[t1]

        fwd_rets = []
        for sym in sub["symbol"]:
            if sym in cols:
                v0 = p0_row[sym]
                v1 = p1_row[sym]
                if pd.notna(v0) and pd.notna(v1) and v0 > 0:
                    fwd_rets.append(float(v1 / v0 - 1.0))
                else:
                    fwd_rets.append(np.nan)
            else:
                fwd_rets.append(np.nan)

        sub["fwd_ret"] = fwd_rets
        med = sub["fwd_ret"].median()
        sub["fwd_excess_ret"] = sub["fwd_ret"] - med if pd.notna(med) else np.nan
        if sub["fwd_ret"].notna().sum() >= 5:
            pct = sub["fwd_ret"].rank(pct=True, method="average")
            sub["fwd_rank"] = pct - 0.5
            sub["fwd_norm"] = norm.ppf(pct.clip(0.005, 0.995))
            sub["fwd_top20"] = np.where(pct.notna(), (pct >= top_quantile).astype(float), np.nan)
        else:
            sub["fwd_rank"] = np.nan
            sub["fwd_norm"] = np.nan
            sub["fwd_top20"] = np.nan
        rows.append(sub)

    return pd.concat(rows, axis=0).reset_index(drop=True)


def _zscore(series: pd.Series) -> pd.Series:
    return (series - series.mean()) / (series.std() + 1e-9)


class MLAlphaRanker:
    """Hybrid regression + top-quintile classification cross-sectional ensemble ranker."""

    def __init__(self, config: MLModelConfig | None = None) -> None:
        self.config = config or MLModelConfig()
        self.feature_cols = list(ENGINEERED_FEATURES)
        self.hgb = HistGradientBoostingRegressor(
            max_iter=self.config.hgb_max_iter,
            max_depth=self.config.hgb_max_depth,
            learning_rate=self.config.hgb_learning_rate,
            min_samples_leaf=self.config.hgb_min_samples_leaf,
            l2_regularization=self.config.hgb_l2_regularization,
            max_features=self.config.hgb_max_features,
            random_state=self.config.random_state,
        )
        self.extra_trees = ExtraTreesRegressor(
            n_estimators=self.config.et_n_estimators,
            max_depth=self.config.et_max_depth,
            min_samples_leaf=self.config.et_min_samples_leaf,
            max_features=self.config.et_max_features,
            n_jobs=1,
            random_state=self.config.random_state,
        )
        self.ridge = Ridge(alpha=self.config.ridge_alpha)
        self.cls_hgb = HistGradientBoostingClassifier(
            max_iter=self.config.cls_hgb_max_iter,
            max_depth=self.config.hgb_max_depth,
            learning_rate=self.config.hgb_learning_rate,
            min_samples_leaf=self.config.hgb_min_samples_leaf,
            l2_regularization=self.config.hgb_l2_regularization,
            max_features=self.config.hgb_max_features,
            random_state=self.config.random_state,
        )
        self.logreg = LogisticRegression(C=self.config.logreg_c, max_iter=300)
        self.has_classifier = False
        self.is_fitted = False

    def fit(self, train_df: pd.DataFrame, target_col: str = "fwd_norm") -> MLAlphaRanker:
        clean = train_df.dropna(subset=[target_col])
        if len(clean) < 100:
            raise ValueError(f"Insufficient labeled rows ({len(clean)}) to train MLAlphaRanker")
        X = clean[self.feature_cols].fillna(0.0).to_numpy(dtype=np.float64)
        y = clean[target_col].to_numpy(dtype=np.float64)
        self.hgb.fit(X, y)
        self.extra_trees.fit(X, y)
        self.ridge.fit(X, y)

        self.has_classifier = False
        if "fwd_top20" in clean.columns:
            cls_clean = clean.dropna(subset=["fwd_top20"])
            if len(cls_clean) >= 100 and cls_clean["fwd_top20"].nunique() == 2:
                X_cls = cls_clean[self.feature_cols].fillna(0.0).to_numpy(dtype=np.float64)
                y_cls = cls_clean["fwd_top20"].to_numpy(dtype=int)
                self.cls_hgb.fit(X_cls, y_cls)
                self.logreg.fit(X_cls, y_cls)
                self.has_classifier = True

        self.is_fitted = True
        return self

    def predict_scores(self, df: pd.DataFrame) -> pd.Series:
        """Return 0..100 percentile scores per ``as_of`` date."""
        if not self.is_fitted:
            raise RuntimeError("MLAlphaRanker must be fitted before predict_scores()")
        if df.empty:
            return pd.Series(dtype=float)

        X = df[self.feature_cols].fillna(0.0).to_numpy(dtype=np.float64)
        p_hgb = pd.Series(self.hgb.predict(X), index=df.index)
        p_et = pd.Series(self.extra_trees.predict(X), index=df.index)
        p_ridge = pd.Series(self.ridge.predict(X), index=df.index)
        p_chgb = (
            pd.Series(self.cls_hgb.predict_proba(X)[:, 1], index=df.index)
            if self.has_classifier
            else None
        )
        p_lr = (
            pd.Series(self.logreg.predict_proba(X)[:, 1], index=df.index)
            if self.has_classifier
            else None
        )

        out = pd.Series(index=df.index, dtype=float)
        for _, grp_idx in df.groupby("as_of", sort=False).groups.items():
            idx = list(grp_idx)
            reg_z = (
                ENSEMBLE_WEIGHTS["hgb_reg"] * _zscore(p_hgb.loc[idx])
                + ENSEMBLE_WEIGHTS["extra_trees"] * _zscore(p_et.loc[idx])
                + ENSEMBLE_WEIGHTS["ridge"] * _zscore(p_ridge.loc[idx])
            )
            if p_chgb is not None and p_lr is not None:
                cls_z = ENSEMBLE_WEIGHTS["hgb_cls"] * _zscore(p_chgb.loc[idx]) + ENSEMBLE_WEIGHTS[
                    "logreg_cls"
                ] * _zscore(p_lr.loc[idx])
                blended = (
                    ENSEMBLE_WEIGHTS["reg_weight"] * reg_z + ENSEMBLE_WEIGHTS["cls_weight"] * cls_z
                )
            else:
                blended = reg_z
            out.loc[idx] = blended.rank(pct=True, method="average") * 100.0
        return out

    def feature_importances(self) -> pd.DataFrame:
        """Combined normalized feature importance across ExtraTrees, Ridge, and LogReg."""
        if not self.is_fitted:
            return pd.DataFrame(
                columns=["feature", "importance", "et_importance", "ridge_coef", "logreg_coef"]
            )
        et_imp = np.asarray(self.extra_trees.feature_importances_, dtype=float)
        et_norm = et_imp / (et_imp.sum() + 1e-12)
        ridge_coef = np.asarray(self.ridge.coef_, dtype=float)
        ridge_norm = np.abs(ridge_coef) / (np.abs(ridge_coef).sum() + 1e-12)
        if self.has_classifier:
            lr_coef = np.asarray(self.logreg.coef_[0], dtype=float)
            lr_norm = np.abs(lr_coef) / (np.abs(lr_coef).sum() + 1e-12)
            combined = 0.50 * et_norm + 0.25 * ridge_norm + 0.25 * lr_norm
        else:
            lr_coef = np.zeros_like(ridge_coef)
            combined = 0.60 * et_norm + 0.40 * ridge_norm
        return (
            pd.DataFrame(
                {
                    "feature": self.feature_cols,
                    "importance": combined,
                    "et_importance": et_norm,
                    "ridge_coef": ridge_coef,
                    "logreg_coef": lr_coef,
                }
            )
            .sort_values("importance", ascending=False)
            .reset_index(drop=True)
        )


def _merge_scores_into_history(history: pl.DataFrame, scored: pd.DataFrame) -> pl.DataFrame:
    """Attach ``ml_alpha_score`` onto the original Polars factor history frame."""
    score_pl = pl.from_pandas(scored[["as_of", "symbol", "ml_alpha_score"]]).with_columns(
        pl.col("as_of").cast(pl.Date),
        pl.col("ml_alpha_score").cast(pl.Float64),
    )
    base = history.drop("ml_alpha_score") if "ml_alpha_score" in history.columns else history
    return base.join(score_pl, on=["as_of", "symbol"], how="left", coalesce=True)


def _rank_ic_stats(scored: pd.DataFrame) -> dict[str, float]:
    ics: list[float] = []
    for _, grp in scored.dropna(subset=["ml_alpha_score", "fwd_ret"]).groupby("as_of", sort=True):
        if len(grp) < 10:
            continue
        ic, _ = spearmanr(grp["ml_alpha_score"], grp["fwd_ret"])
        if np.isfinite(ic):
            ics.append(float(ic))
    if not ics:
        return {"mean_rank_ic": 0.0, "ic_ir": 0.0, "ic_hit_rate": 0.0, "ic_periods": 0}
    arr = np.asarray(ics)
    std = float(arr.std(ddof=1)) if len(arr) > 1 else 0.0
    return {
        "mean_rank_ic": float(arr.mean()),
        "ic_ir": float(arr.mean() / std * np.sqrt(12.0)) if std > 1e-9 else 0.0,
        "ic_hit_rate": float((arr > 0).mean()),
        "ic_periods": len(ics),
    }


def score_walk_forward(
    history: pl.DataFrame,
    adjusted_prices: pd.DataFrame,
    config: MLModelConfig | None = None,
) -> tuple[pl.DataFrame, MLAlphaRanker, dict[str, float]]:
    """Generate leak-free walk-forward ``ml_alpha_score`` across rebalance dates.

    Returns ``(history_with_scores, latest_fitted_model, ic_metrics)``.
    """
    cfg = config or MLModelConfig()
    feats = prepare_cross_sectional_features(history)
    panel = attach_forward_targets(feats, adjusted_prices, top_quantile=cfg.top_quantile)
    dates = sorted(panel["as_of"].unique())
    if len(dates) <= cfg.min_train_months + 1:
        raise ValueError(
            f"Need more than {cfg.min_train_months + 1} rebalance dates, got {len(dates)}"
        )

    scored_parts: list[pd.DataFrame] = []
    model: MLAlphaRanker | None = None
    steps_since_fit = cfg.refit_every_months

    for idx in range(cfg.min_train_months, len(dates)):
        cur_date = dates[idx]
        test_slice = panel[panel["as_of"] == cur_date].copy()
        if len(test_slice) < 10:
            continue

        if model is None or steps_since_fit >= cfg.refit_every_months:
            # Purge gap of 1 period: labels from d[j] span d[j] -> d[j+1], so j <= idx - 2
            # guarantees the training target period ends strictly before cur_date.
            cutoff_idx = max(0, idx - 1)
            start_idx = max(0, cutoff_idx - cfg.rolling_train_months)
            train_dates = set(dates[start_idx:cutoff_idx])
            train_slice = panel[panel["as_of"].isin(train_dates) & panel["fwd_norm"].notna()]
            if len(train_slice) >= 200:
                model = MLAlphaRanker(cfg).fit(train_slice)
                steps_since_fit = 0

        if model is None or not model.is_fitted:
            continue

        steps_since_fit += 1
        test_slice["ml_alpha_score"] = model.predict_scores(test_slice)
        scored_parts.append(test_slice)

    if not scored_parts or model is None:
        raise RuntimeError("Walk-forward scoring produced no valid predictions")

    scored_all = pd.concat(scored_parts, axis=0).reset_index(drop=True)
    ic_stats = _rank_ic_stats(scored_all)

    # Fit final production model on the most recent rolling window of all labeled dates
    labeled_dates = sorted(panel.dropna(subset=["fwd_norm"])["as_of"].unique())
    prod_dates = set(labeled_dates[-cfg.rolling_train_months :])
    prod_train = panel[panel["as_of"].isin(prod_dates) & panel["fwd_norm"].notna()]
    final_model = MLAlphaRanker(cfg).fit(prod_train)

    return _merge_scores_into_history(history, scored_all), final_model, ic_stats


def train_and_evaluate_split(
    history: pl.DataFrame,
    adjusted_prices: pd.DataFrame,
    *,
    train_end: date = date(2021, 12, 31),
    top_n: int = 20,
    hold_buffer: float = 1.0,
    config: MLModelConfig | None = None,
) -> dict[str, Any]:
    """Strict train/test split: train on ``as_of <= train_end``, test out-of-sample after.

    Runs ``bt`` + ``IndiaDeliveryCosts`` on the exact same OOS window for ``ml_alpha``
    and all rule-based styles (``blend``, ``quality``, ``value``, ``momentum``).
    """
    cfg = config or MLModelConfig()
    feats = prepare_cross_sectional_features(history)
    panel = attach_forward_targets(feats, adjusted_prices, top_quantile=cfg.top_quantile)

    dates = sorted(panel["as_of"].unique())
    train_dates_all = [d for d in dates if d <= train_end]
    oos_dates = [d for d in dates if d > train_end]
    if len(train_dates_all) < 12 or len(oos_dates) < 6:
        raise ValueError(
            f"Insufficient split dates: train={len(train_dates_all)}, oos={len(oos_dates)}"
        )

    # Purge the final training date whose forward return crosses into the OOS window
    purged_train_dates = set(train_dates_all[:-1])
    train_df = panel[panel["as_of"].isin(purged_train_dates) & panel["fwd_norm"].notna()]
    oos_df = panel[panel["as_of"].isin(oos_dates)].copy()

    split_model = MLAlphaRanker(cfg).fit(train_df)
    oos_df["ml_alpha_score"] = split_model.predict_scores(oos_df)
    oos_ic = _rank_ic_stats(oos_df)

    oos_history = _merge_scores_into_history(
        history.filter(pl.col("as_of") > train_end),
        oos_df,
    )

    oos_start = oos_dates[0]
    oos_end = oos_dates[-1]
    comparison: dict[str, dict[str, float]] = {}
    ml_result = None

    for style in ("ml_alpha", "blend", "quality", "value", "momentum"):
        bt_cfg = StrategyConfig(
            style=style,
            top_n=top_n,
            start=oos_start,
            end=oos_end,
            every_months=1,
            hold_buffer=hold_buffer,
        )
        res = run_backtest(oos_history, adjusted_prices, bt_cfg, baseline_draws=200)
        comparison[style] = res.stats
        if style == "ml_alpha":
            ml_result = res

    return {
        "split_model": split_model,
        "train_dates": (str(min(purged_train_dates)), str(max(purged_train_dates))),
        "train_rows": int(len(train_df)),
        "oos_dates": (str(oos_start), str(oos_end)),
        "oos_ic": oos_ic,
        "ml_result": ml_result,
        "comparison": comparison,
    }


def save_model_artifacts(
    model: MLAlphaRanker,
    *,
    history_scored: pl.DataFrame,
    walk_forward_result: Any,
    walk_forward_ic: dict[str, float],
    split_report: dict[str, Any] | None = None,
    out_dir: Path = Path("data/models"),
) -> dict[str, Path]:
    """Persist trained model bundle, metadata JSON, feature importances, and latest picks."""
    out_dir.mkdir(parents=True, exist_ok=True)
    model_path = out_dir / "ml_alpha_model.joblib"
    meta_path = out_dir / "ml_alpha_metadata.json"
    picks_path = out_dir / "ml_alpha_latest_picks.csv"
    fi_path = out_dir / "ml_alpha_feature_importance.csv"

    joblib.dump(model, model_path)
    fi_df = model.feature_importances()
    fi_df.to_csv(fi_path, index=False)

    # Latest picks scored with the production model
    latest_as_of = history_scored["as_of"].max()
    latest_raw = history_scored.filter(pl.col("as_of") == latest_as_of)
    latest_feats = prepare_cross_sectional_features(latest_raw)
    if not latest_feats.empty:
        latest_feats["ml_alpha_score"] = model.predict_scores(latest_feats)
        latest_joined = (
            latest_raw.select(
                [
                    c
                    for c in (
                        "symbol",
                        "as_of",
                        "close_adj",
                        "market_cap_cr",
                        "pe_ttm",
                        "roe_ttm",
                        "ret_1m",
                        "ret_6m",
                        "ret_12m",
                        "blend_score",
                    )
                    if c in latest_raw.columns
                ]
            )
            .to_pandas()
            .merge(latest_feats[["symbol", "ml_alpha_score"]], on="symbol", how="inner")
            .sort_values("ml_alpha_score", ascending=False)
        )
        latest_joined.head(30).to_csv(picks_path, index=False)
        pick_cols = [
            c for c in ("symbol", "close_adj", "ml_alpha_score") if c in latest_joined.columns
        ]
        top_picks = latest_joined.head(15)[pick_cols].to_dict(orient="records")
    else:
        top_picks = []

    metadata: dict[str, Any] = {
        "model_name": "MLAlphaRanker",
        "trained_at_utc": datetime.now(UTC).isoformat(),
        "config": asdict(model.config),
        "ensemble_weights": ENSEMBLE_WEIGHTS,
        "features": model.feature_cols,
        "latest_as_of": str(latest_as_of),
        "walk_forward_ic": walk_forward_ic,
        "walk_forward_stats": walk_forward_result.stats,
        "top_features": fi_df.head(10).to_dict(orient="records"),
        "latest_top_picks": top_picks,
    }
    if split_report is not None:
        metadata["oos_split"] = {
            "train_dates": split_report["train_dates"],
            "train_rows": split_report["train_rows"],
            "oos_dates": split_report["oos_dates"],
            "oos_ic": split_report["oos_ic"],
            "comparison": {
                k: {
                    m: float(v)
                    for m, v in stats.items()
                    if m
                    in (
                        "cagr",
                        "sharpe",
                        "max_drawdown",
                        "excess_cagr",
                        "beats_random_share",
                        "avg_turnover",
                    )
                }
                for k, stats in split_report["comparison"].items()
            },
        }

    meta_path.write_text(json.dumps(metadata, indent=2, default=str), encoding="utf-8")
    return {
        "model": model_path,
        "metadata": meta_path,
        "picks": picks_path,
        "feature_importance": fi_path,
    }


__all__ = [
    "BASE_FACTOR_FEATURES",
    "ENGINEERED_FEATURES",
    "ENSEMBLE_WEIGHTS",
    "MLAlphaRanker",
    "MLModelConfig",
    "attach_forward_targets",
    "prepare_cross_sectional_features",
    "save_model_artifacts",
    "score_walk_forward",
    "train_and_evaluate_split",
]
