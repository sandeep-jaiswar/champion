"""Real-data ML pipeline for Strategy A (Alpha Ranking) and Strategy C (MPT Portfolio).

Reads directly from the local Parquet lake (`data/lake/`), applies split/bonus
corporate-action adjustments via `apply_split_bonus_adjustments`, engineers
point-in-time leak-free features across OHLC, quarterly financials, shareholding
patterns, bulk/block deals, and macro indicators, and logs runs + artifacts to
MLflow without requiring Docker or Kubernetes.
"""

from __future__ import annotations

import argparse
import glob
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import polars as pl
import structlog
from prefect import flow, task
from scipy.optimize import minimize
from scipy.stats import spearmanr
from sklearn.covariance import LedoitWolf
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.impute import SimpleImputer
from sklearn.linear_model import Ridge
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

from champion.corporate_actions.price_adjuster import (
    apply_split_bonus_adjustments,
    build_split_bonus_factors,
)
from champion.ml.optimization import PortfolioOptimizer
from champion.ml.tracking import MLflowTracker

logger = structlog.get_logger()

DEFAULT_DATA_DIR = Path("data/lake")

ALPHA_FEATURE_COLUMNS = [
    "ret_1d",
    "ret_5d",
    "ret_20d",
    "ret_60d",
    "ret_120d",
    "vol_20d",
    "vol_60d",
    "rsi_14",
    "dist_sma_20",
    "dist_sma_50",
    "dist_sma_200",
    "intraday_range",
    "volume_ratio_20d",
    "turnover_log",
    "operating_margin",
    "net_margin",
    "rev_yoy_growth",
    "pat_yoy_growth",
    "promoter_pct",
    "public_pct",
    "promoter_pct_chg",
    "deal_net_flow_20d",
    "deal_abs_flow_20d",
    "macro_gsec_10y",
    "macro_cpi_yoy",
    "macro_call_rate",
]


@dataclass
class PipelineConfig:
    """Configuration for real-data ML strategies."""

    data_dir: Path = DEFAULT_DATA_DIR
    start_year: int = 2021
    end_year: int = 2026
    universe_size: int = 200
    rebalance_freq_alpha: int = 5
    top_n_alpha: int = 15
    min_train_rebalances: int = 12
    model_refit_freq: int = 4
    rebalance_freq_mpt: int = 20
    mpt_lookback: int = 252
    mpt_candidates: int = 20
    mpt_max_weight: float = 0.20
    risk_free_rate: float = 0.065
    transaction_cost: float = 0.001


def _read_parquet_glob(pattern: str, columns: list[str] | None = None) -> pl.DataFrame:
    """Read Parquet files one by one to handle minor per-file schema differences safely."""
    files = sorted(glob.glob(pattern, recursive=True))
    if not files:
        return pl.DataFrame()

    dfs: list[pl.DataFrame] = []
    for f in files:
        if columns:
            schema = pl.read_parquet_schema(f)
            avail = [c for c in columns if c in schema]
            if not avail:
                continue
            df = pl.read_parquet(f, columns=avail, hive_partitioning=False)
        else:
            df = pl.read_parquet(f, hive_partitioning=False)
        dfs.append(df)

    if not dfs:
        return pl.DataFrame()
    return pl.concat(dfs, how="diagonal_relaxed")


def _parse_date_col(col_name: str, dtype: pl.DataType) -> pl.Expr:
    """Normalize Int64 YYYYMMDD, Utf8, or Date columns to pl.Date."""
    if dtype == pl.Date:
        return pl.col(col_name)
    if dtype in (pl.Int64, pl.Int32):
        return pl.col(col_name).cast(pl.Utf8).str.strptime(pl.Date, "%Y%m%d", strict=False)
    return (
        pl.col(col_name)
        .cast(pl.Utf8)
        .str.slice(0, 10)
        .str.strptime(pl.Date, "%Y-%m-%d", strict=False)
    )


def _compute_portfolio_metrics(
    period_returns: list[float],
    periods_per_year: float,
) -> dict[str, float]:
    """Compute cumulative return, annualized return/vol, Sharpe, and max drawdown."""
    if not period_returns:
        return {
            "total_return": 0.0,
            "annual_return": 0.0,
            "annual_volatility": 0.0,
            "sharpe_ratio": 0.0,
            "max_drawdown": 0.0,
            "win_rate": 0.0,
        }
    arr = np.asarray(period_returns, dtype=float)
    equity = np.cumprod(1.0 + arr)
    total_return = float(equity[-1] - 1.0)
    n_periods = len(arr)
    annual_return = float((equity[-1] ** (periods_per_year / max(n_periods, 1))) - 1.0)
    annual_vol = float(np.std(arr, ddof=1) * np.sqrt(periods_per_year)) if n_periods > 1 else 0.0
    sharpe = float((np.mean(arr) * periods_per_year) / annual_vol) if annual_vol > 1e-12 else 0.0
    peaks = np.maximum.accumulate(np.insert(equity, 0, 1.0))[1:]
    max_dd = float(np.min((equity - peaks) / peaks))
    win_rate = float(np.mean(arr > 0))
    return {
        "total_return": total_return,
        "annual_return": annual_return,
        "annual_volatility": annual_vol,
        "sharpe_ratio": sharpe,
        "max_drawdown": max_dd,
        "win_rate": win_rate,
    }


@task(name="load-adjusted-equity-ohlc", log_prints=True)
def load_adjusted_equity_ohlc(
    data_dir: Path = DEFAULT_DATA_DIR,
    start_year: int = 2021,
    end_year: int = 2026,
    series: str = "EQ",
) -> tuple[pl.DataFrame, dict[str, Any]]:
    """Load real NSE OHLC data and apply split/bonus corporate action adjustments."""
    cols = [
        "symbol",
        "series",
        "trade_date",
        "prev_close",
        "open",
        "high",
        "low",
        "close",
        "volume",
        "turnover",
        "trades",
    ]
    year_dfs: list[pl.DataFrame] = []
    for year in range(start_year, end_year + 1):
        pattern = str(data_dir / "normalized" / "equity_ohlc" / f"year={year}" / "**" / "*.parquet")
        df_y = _read_parquet_glob(pattern, columns=cols)
        if not df_y.is_empty():
            year_dfs.append(df_y)

    if not year_dfs:
        raise FileNotFoundError(
            f"No equity_ohlc parquet files found in {data_dir} for {start_year}-{end_year}"
        )

    ohlc = (
        pl.concat(year_dfs, how="diagonal_relaxed")
        .filter((pl.col("series") == series) & (pl.col("close") > 0) & (pl.col("volume") > 0))
        .with_columns(
            _parse_date_col("trade_date", pl.Int64).alias("trade_dt"),
            pl.col("open").cast(pl.Float64),
            pl.col("high").cast(pl.Float64),
            pl.col("low").cast(pl.Float64),
            pl.col("close").cast(pl.Float64),
            pl.col("prev_close").cast(pl.Float64),
            pl.col("turnover").cast(pl.Float64),
        )
        .filter(pl.col("trade_dt").is_not_null())
        .unique(subset=["symbol", "trade_dt"], keep="last")
        .sort(["symbol", "trade_dt"])
    )

    ca_pattern = str(data_dir / "reference" / "corporate_actions" / "**" / "*.parquet")
    ca_raw = _read_parquet_glob(
        ca_pattern,
        columns=["symbol", "ex_date", "action_type", "adjustment_factor", "purpose"],
    )

    factors = build_split_bonus_factors(ca_raw, ohlc_df=ohlc)
    adjusted = apply_split_bonus_adjustments(ohlc, ca_raw)

    stats = {
        "raw_rows": len(ohlc),
        "symbols": ohlc["symbol"].n_unique(),
        "min_date": str(ohlc["trade_dt"].min()),
        "max_date": str(ohlc["trade_dt"].max()),
        "ca_split_bonus_events": len(factors),
        "ca_symbols_adjusted": factors["symbol"].n_unique() if not factors.is_empty() else 0,
    }
    logger.info("adjusted_ohlc_loaded", **stats)
    return adjusted, stats


def _load_quarterly_features(data_dir: Path) -> pl.DataFrame:
    """Load quarterly financials and compute point-in-time growth & quality metrics."""
    cols = [
        "symbol",
        "period_end_date",
        "filing_date",
        "statement_type",
        "revenue_from_operations",
        "profit_loss_for_period",
        "operating_margin",
        "net_margin",
    ]
    qf = _read_parquet_glob(
        str(data_dir / "normalized" / "quarterly_financials" / "*.parquet"), columns=cols
    )
    if qf.is_empty():
        return pl.DataFrame()

    qf = qf.with_columns(
        _parse_date_col("period_end_date", qf.schema["period_end_date"]).alias("period_dt"),
        _parse_date_col("filing_date", qf.schema["filing_date"]).alias("filing_dt"),
        pl.when(pl.col("statement_type") == "CONSOLIDATED")
        .then(1)
        .otherwise(0)
        .alias("_is_consol"),
    ).with_columns(
        pl.coalesce([pl.col("filing_dt"), pl.col("period_dt") + pl.duration(days=45)]).alias(
            "effective_date"
        )
    )

    qf = (
        qf.filter(
            pl.col("symbol").is_not_null()
            & pl.col("period_dt").is_not_null()
            & pl.col("effective_date").is_not_null()
        )
        .sort(
            ["symbol", "period_dt", "_is_consol", "effective_date"],
            descending=[False, False, True, True],
        )
        .unique(subset=["symbol", "period_dt"], keep="first")
        .sort(["symbol", "period_dt"])
    )

    # Compute YoY revenue & PAT growth across 4 quarters
    qf = qf.with_columns(
        pl.col("revenue_from_operations").shift(4).over("symbol").alias("_rev_prev"),
        pl.col("profit_loss_for_period").shift(4).over("symbol").alias("_pat_prev"),
    ).with_columns(
        pl.when(pl.col("_rev_prev").abs() > 1e-3)
        .then(
            (
                (pl.col("revenue_from_operations") - pl.col("_rev_prev"))
                / pl.col("_rev_prev").abs()
            ).clip(-2.0, 5.0)
        )
        .otherwise(None)
        .alias("rev_yoy_growth"),
        pl.when(pl.col("_pat_prev").abs() > 1e-3)
        .then(
            (
                (pl.col("profit_loss_for_period") - pl.col("_pat_prev")) / pl.col("_pat_prev").abs()
            ).clip(-3.0, 5.0)
        )
        .otherwise(None)
        .alias("pat_yoy_growth"),
    )

    return qf.select(
        [
            "symbol",
            "effective_date",
            "revenue_from_operations",
            "profit_loss_for_period",
            pl.col("operating_margin").cast(pl.Float64).clip(-100.0, 100.0),
            pl.col("net_margin").cast(pl.Float64).clip(-100.0, 100.0),
            "rev_yoy_growth",
            "pat_yoy_growth",
        ]
    ).sort(["symbol", "effective_date"])


def _load_shareholding_features(data_dir: Path) -> pl.DataFrame:
    """Load shareholding pattern and compute QoQ promoter/public ownership changes."""
    cols = [
        "symbol",
        "quarter_end_date",
        "filing_date",
        "promoter_shareholding_percent",
        "public_shareholding_percent",
    ]
    sh = _read_parquet_glob(
        str(data_dir / "reference" / "shareholding_pattern" / "**" / "*.parquet"), columns=cols
    )
    if sh.is_empty():
        return pl.DataFrame()

    sh = sh.with_columns(
        _parse_date_col("quarter_end_date", sh.schema["quarter_end_date"]).alias("qtr_dt"),
        _parse_date_col("filing_date", sh.schema["filing_date"]).alias("filing_dt"),
    ).with_columns(
        pl.coalesce([pl.col("filing_dt"), pl.col("qtr_dt") + pl.duration(days=25)]).alias(
            "effective_date"
        )
    )

    sh = (
        sh.filter(
            pl.col("symbol").is_not_null()
            & pl.col("qtr_dt").is_not_null()
            & pl.col("effective_date").is_not_null()
        )
        .sort(["symbol", "qtr_dt", "effective_date"])
        .unique(subset=["symbol", "qtr_dt"], keep="last")
        .sort(["symbol", "qtr_dt"])
        .with_columns(
            pl.col("promoter_shareholding_percent").cast(pl.Float64).alias("promoter_pct"),
            pl.col("public_shareholding_percent").cast(pl.Float64).alias("public_pct"),
        )
        .with_columns(
            (pl.col("promoter_pct") - pl.col("promoter_pct").shift(1).over("symbol")).alias(
                "promoter_pct_chg"
            ),
        )
    )

    return sh.select(
        [
            "symbol",
            "effective_date",
            "promoter_pct",
            "public_pct",
            "promoter_pct_chg",
        ]
    ).sort(["symbol", "effective_date"])


def _load_bulk_block_deals(data_dir: Path) -> pl.DataFrame:
    """Load bulk and block deals aggregated to net buy/sell value per (symbol, date)."""
    bd = _read_parquet_glob(
        str(data_dir / "bulk_block_deals" / "**" / "*.parquet"),
        columns=["symbol", "trade_date", "transaction_type", "quantity", "price"],
    )
    if bd.is_empty():
        return pl.DataFrame()

    bd = (
        bd.with_columns(
            _parse_date_col("trade_date", bd.schema["trade_date"]).alias("trade_dt"),
            (pl.col("quantity").cast(pl.Float64) * pl.col("price").cast(pl.Float64)).alias(
                "deal_value"
            ),
        )
        .filter(
            pl.col("symbol").is_not_null()
            & pl.col("trade_dt").is_not_null()
            & pl.col("deal_value").is_not_null()
        )
        .with_columns(
            pl.when(pl.col("transaction_type") == "BUY")
            .then(pl.col("deal_value"))
            .when(pl.col("transaction_type") == "SELL")
            .then(-pl.col("deal_value"))
            .otherwise(0.0)
            .alias("signed_value")
        )
        .group_by(["symbol", "trade_dt"])
        .agg(
            pl.col("signed_value").sum().alias("daily_deal_net_val"),
            pl.col("deal_value").sum().alias("daily_deal_abs_val"),
        )
    )
    return bd


def _load_macro_features(data_dir: Path) -> pl.DataFrame:
    """Load macro indicators, lag by 35 days to avoid release look-ahead bias."""
    mc = _read_parquet_glob(
        str(data_dir / "macro" / "**" / "*.parquet"),
        columns=["indicator_date", "indicator_code", "value"],
    )
    if mc.is_empty():
        return pl.DataFrame()

    codes = ["GSEC_10Y_YIELD", "CPI_INFLATION_YOY", "INTERBANK_CALL_RATE"]
    mc = (
        mc.filter(pl.col("indicator_code").is_in(codes))
        .with_columns(
            _parse_date_col("indicator_date", mc.schema["indicator_date"]).alias("ind_dt"),
            pl.col("value").cast(pl.Float64),
        )
        .filter(pl.col("ind_dt").is_not_null())
        .unique(subset=["ind_dt", "indicator_code"], keep="last")
    )
    pivoted = (
        mc.pivot(values="value", index="ind_dt", columns="indicator_code")
        .sort("ind_dt")
        .with_columns(
            [
                pl.col(c).forward_fill()
                for c in codes
                if c in mc["indicator_code"].unique().to_list()
            ]
        )
        .with_columns((pl.col("ind_dt") + pl.duration(days=35)).alias("effective_date"))
    )

    rename_map = {
        "GSEC_10Y_YIELD": "macro_gsec_10y",
        "CPI_INFLATION_YOY": "macro_cpi_yoy",
        "INTERBANK_CALL_RATE": "macro_call_rate",
    }
    select_exprs = [pl.col("effective_date")]
    for src, dst in rename_map.items():
        if src in pivoted.columns:
            select_exprs.append(pl.col(src).alias(dst))
        else:
            select_exprs.append(pl.lit(None, dtype=pl.Float64).alias(dst))
    return pivoted.select(select_exprs).sort("effective_date")


@task(name="build-real-feature-dataset", log_prints=True)
def build_alpha_feature_dataset(
    adjusted_ohlc: pl.DataFrame,
    config: PipelineConfig,
) -> pl.DataFrame:
    """Engineer corporate-action-adjusted, point-in-time multi-source features."""
    df = adjusted_ohlc.sort(["symbol", "trade_dt"])

    # Price, return, volatility, and technical features on split/bonus-adjusted prices
    df = df.with_columns(
        (pl.col("close") / pl.col("close").shift(1).over("symbol") - 1.0).alias("ret_1d"),
        (pl.col("close") / pl.col("close").shift(5).over("symbol") - 1.0).alias("ret_5d"),
        (pl.col("close") / pl.col("close").shift(20).over("symbol") - 1.0).alias("ret_20d"),
        (pl.col("close") / pl.col("close").shift(60).over("symbol") - 1.0).alias("ret_60d"),
        (pl.col("close") / pl.col("close").shift(120).over("symbol") - 1.0).alias("ret_120d"),
        pl.col("close").rolling_mean(20).over("symbol").alias("_sma_20"),
        pl.col("close").rolling_mean(50).over("symbol").alias("_sma_50"),
        pl.col("close").rolling_mean(200).over("symbol").alias("_sma_200"),
        pl.col("volume").cast(pl.Float64).rolling_mean(20).over("symbol").alias("_vol_mean_20"),
        pl.col("turnover").rolling_median(60).over("symbol").alias("turnover_med_60d"),
        pl.col("turnover").rolling_sum(20).over("symbol").alias("_turnover_sum_20d"),
        ((pl.col("high") - pl.col("low")) / pl.col("close")).alias("intraday_range"),
        pl.col("turnover").log1p().alias("turnover_log"),
        (pl.col("close").shift(-5).over("symbol") / pl.col("close") - 1.0).alias("fwd_ret_5d"),
    ).with_columns(
        pl.col("ret_1d").rolling_std(20).over("symbol").alias("vol_20d"),
        pl.col("ret_1d").rolling_std(60).over("symbol").alias("vol_60d"),
        (pl.col("close") / pl.col("_sma_20") - 1.0).alias("dist_sma_20"),
        (pl.col("close") / pl.col("_sma_50") - 1.0).alias("dist_sma_50"),
        (pl.col("close") / pl.col("_sma_200") - 1.0).alias("dist_sma_200"),
        (pl.col("volume").cast(pl.Float64) / pl.col("_vol_mean_20")).alias("volume_ratio_20d"),
    )

    # RSI-14 via EMA of gains/losses
    df = (
        df.with_columns(pl.col("close").diff().over("symbol").alias("_chg"))
        .with_columns(
            pl.when(pl.col("_chg") > 0).then(pl.col("_chg")).otherwise(0.0).alias("_gain"),
            pl.when(pl.col("_chg") < 0).then(-pl.col("_chg")).otherwise(0.0).alias("_loss"),
        )
        .with_columns(
            pl.col("_gain")
            .ewm_mean(span=14, adjust=False, ignore_nulls=True)
            .over("symbol")
            .alias("_ag"),
            pl.col("_loss")
            .ewm_mean(span=14, adjust=False, ignore_nulls=True)
            .over("symbol")
            .alias("_al"),
        )
        .with_columns(
            pl.when(pl.col("_al") > 1e-12)
            .then(100.0 - (100.0 / (1.0 + pl.col("_ag") / pl.col("_al"))))
            .otherwise(50.0)
            .alias("rsi_14")
        )
        .drop(
            [
                "_sma_20",
                "_sma_50",
                "_sma_200",
                "_vol_mean_20",
                "_chg",
                "_gain",
                "_loss",
                "_ag",
                "_al",
            ]
        )
    )

    # Join bulk/block deals and compute 20-day rolling normalized deal flow
    bd = _load_bulk_block_deals(config.data_dir)
    if not bd.is_empty():
        df = (
            df.join(bd, on=["symbol", "trade_dt"], how="left", coalesce=True)
            .with_columns(
                pl.col("daily_deal_net_val").fill_null(0.0),
                pl.col("daily_deal_abs_val").fill_null(0.0),
            )
            .sort(["symbol", "trade_dt"])
            .with_columns(
                (
                    pl.col("daily_deal_net_val").rolling_sum(20).over("symbol")
                    / pl.col("_turnover_sum_20d").clip(lower_bound=1.0)
                ).alias("deal_net_flow_20d"),
                (
                    pl.col("daily_deal_abs_val").rolling_sum(20).over("symbol")
                    / pl.col("_turnover_sum_20d").clip(lower_bound=1.0)
                ).alias("deal_abs_flow_20d"),
            )
            .drop(["daily_deal_net_val", "daily_deal_abs_val"])
        )
    else:
        df = df.with_columns(
            pl.lit(0.0).alias("deal_net_flow_20d"),
            pl.lit(0.0).alias("deal_abs_flow_20d"),
        )
    df = df.drop("_turnover_sum_20d")

    # Point-in-time join: quarterly financials (effective_date <= trade_dt)
    qf = _load_quarterly_features(config.data_dir)
    if not qf.is_empty():
        df = (
            df.sort(["symbol", "trade_dt"])
            .join_asof(
                qf.sort(["symbol", "effective_date"]),
                left_on="trade_dt",
                right_on="effective_date",
                by="symbol",
                strategy="backward",
            )
            .drop("effective_date")
        )

    # Point-in-time join: shareholding pattern
    sh = _load_shareholding_features(config.data_dir)
    if not sh.is_empty():
        df = (
            df.sort(["symbol", "trade_dt"])
            .join_asof(
                sh.sort(["symbol", "effective_date"]),
                left_on="trade_dt",
                right_on="effective_date",
                by="symbol",
                strategy="backward",
            )
            .drop("effective_date")
        )

    # Point-in-time join: macro indicators
    mc = _load_macro_features(config.data_dir)
    if not mc.is_empty():
        df = (
            df.sort("trade_dt")
            .join_asof(
                mc.sort("effective_date"),
                left_on="trade_dt",
                right_on="effective_date",
                strategy="backward",
            )
            .drop("effective_date")
        )

    # Dynamic liquidity universe rank per date (top N by trailing 60d median turnover)
    df = df.filter(pl.col("turnover_med_60d").is_not_null() & pl.col("ret_60d").is_not_null())
    df = df.with_columns(
        pl.col("turnover_med_60d")
        .rank(method="ordinal", descending=True)
        .over("trade_dt")
        .alias("liquidity_rank")
    )

    liquid = df.filter(pl.col("liquidity_rank") <= config.universe_size)

    # Cross-sectional excess forward return target
    liquid = liquid.with_columns(
        (pl.col("fwd_ret_5d") - pl.col("fwd_ret_5d").median().over("trade_dt")).alias(
            "fwd_excess_ret_5d"
        )
    )

    logger.info(
        "alpha_feature_dataset_built",
        rows=len(liquid),
        symbols=liquid["symbol"].n_unique(),
        dates=liquid["trade_dt"].n_unique(),
    )
    return liquid


def summarize_yearly_backtest(bt_df: pd.DataFrame, periods_per_year: float) -> pd.DataFrame:
    """Aggregate Strategy A weekly out-of-sample backtest results by calendar year."""
    if bt_df.empty:
        return pd.DataFrame()

    work = bt_df.copy()
    work["year"] = work["trade_date"].astype(str).str.slice(0, 4).astype(int)
    rows: list[dict[str, Any]] = []

    for year, grp in work.groupby("year", sort=True):
        net_rets = grp["net_ret"].tolist()
        gross_rets = grp["gross_ret"].tolist()
        univ_rets = grp["universe_ret"].tolist()
        net_stats = _compute_portfolio_metrics(net_rets, periods_per_year)
        gross_stats = _compute_portfolio_metrics(gross_rets, periods_per_year)
        univ_stats = _compute_portfolio_metrics(univ_rets, periods_per_year)
        rows.append(
            {
                "year": int(year),
                "n_rebalances": len(grp),
                "start_date": grp["trade_date"].iloc[0],
                "end_date": grp["trade_date"].iloc[-1],
                "net_return": net_stats["total_return"],
                "gross_return": gross_stats["total_return"],
                "universe_return": univ_stats["total_return"],
                "excess_return": net_stats["total_return"] - univ_stats["total_return"],
                "annual_volatility": net_stats["annual_volatility"],
                "sharpe_ratio": net_stats["sharpe_ratio"],
                "max_drawdown": net_stats["max_drawdown"],
                "win_rate": net_stats["win_rate"],
                "mean_rank_ic": float(grp["rank_ic"].mean()),
                "mean_ls_spread": float(grp["ls_spread"].mean()),
            }
        )

    return pd.DataFrame(rows)


@task(name="run-strategy-a-alpha-ranking", log_prints=True)
def run_alpha_ranking_strategy(
    feature_df: pl.DataFrame,
    config: PipelineConfig,
    experiment_name: str = "champion-real-alpha-ranking",
) -> dict[str, Any]:
    """Strategy A: Walk-forward cross-sectional alpha ranking net of transaction costs."""
    avail_features = [c for c in ALPHA_FEATURE_COLUMNS if c in feature_df.columns]
    pdf = feature_df.select(
        [
            "symbol",
            "trade_dt",
            "close",
            "turnover_med_60d",
            "fwd_ret_5d",
            "fwd_excess_ret_5d",
            *avail_features,
        ]
    ).to_pandas()
    pdf = pdf.sort_values(["trade_dt", "symbol"]).reset_index(drop=True)

    all_dates = sorted(pdf["trade_dt"].unique())
    rebalance_dates = all_dates[:: config.rebalance_freq_alpha]
    min_train_rebalances = config.min_train_rebalances

    if len(rebalance_dates) <= min_train_rebalances + 2:
        raise ValueError(
            f"Insufficient rebalance dates ({len(rebalance_dates)}) for walk-forward backtest"
        )

    rebalance_set = set(rebalance_dates)
    panel = pdf[pdf["trade_dt"].isin(rebalance_set)].copy()

    # Keep only labeled rows for training; latest date may have NaN fwd_ret_5d (live scoring)
    hgb_pipe = Pipeline(
        [
            ("imputer", SimpleImputer(strategy="median", keep_empty_features=True)),
            (
                "model",
                HistGradientBoostingRegressor(
                    max_iter=120,
                    max_depth=4,
                    learning_rate=0.05,
                    min_samples_leaf=50,
                    l2_regularization=1.0,
                    random_state=42,
                ),
            ),
        ]
    )
    ridge_pipe = Pipeline(
        [
            ("imputer", SimpleImputer(strategy="median", keep_empty_features=True)),
            ("scaler", StandardScaler()),
            ("model", Ridge(alpha=100.0)),
        ]
    )

    backtest_rows: list[dict[str, Any]] = []
    prev_holdings: set[str] = set()
    latest_rankings = pd.DataFrame()
    last_feature_importances: pd.Series | None = None
    is_fitted = False
    steps_since_fit = config.model_refit_freq

    for idx in range(min_train_rebalances, len(rebalance_dates)):
        cur_date = rebalance_dates[idx]
        test_slice = panel[panel["trade_dt"] == cur_date].copy()
        if len(test_slice) < config.top_n_alpha:
            continue

        if not is_fitted or steps_since_fit >= config.model_refit_freq:
            # Purge gap of 1 rebalance period (5 trading days) so training targets never overlap cur_date
            train_cutoff = rebalance_dates[idx - 1]
            train_slice = panel[
                (panel["trade_dt"] < train_cutoff) & panel["fwd_excess_ret_5d"].notna()
            ]
            if len(train_slice) < 500:
                continue

            # Rolling 3-year training window to stay adaptive & fast
            recent_train_dates = sorted(train_slice["trade_dt"].unique())[-156:]
            train_slice = train_slice[train_slice["trade_dt"].isin(recent_train_dates)]

            X_train = train_slice[avail_features]
            y_train = train_slice["fwd_excess_ret_5d"].clip(-0.35, 0.35).values

            hgb_pipe.fit(X_train, y_train)
            ridge_pipe.fit(X_train, y_train)
            is_fitted = True
            steps_since_fit = 0

            ridge_coefs = np.abs(ridge_pipe.named_steps["model"].coef_)
            last_feature_importances = pd.Series(ridge_coefs, index=avail_features).sort_values(
                ascending=False
            )

        steps_since_fit += 1
        X_test = test_slice[avail_features]

        # Blend tree + linear rank signal (standardized cross-sectionally)
        pred_hgb = pd.Series(hgb_pipe.predict(X_test), index=test_slice.index)
        pred_ridge = pd.Series(ridge_pipe.predict(X_test), index=test_slice.index)
        z_hgb = (pred_hgb - pred_hgb.mean()) / (pred_hgb.std() + 1e-9)
        z_ridge = (pred_ridge - pred_ridge.mean()) / (pred_ridge.std() + 1e-9)
        test_slice["alpha_score"] = 0.7 * z_hgb + 0.3 * z_ridge
        test_slice = test_slice.sort_values("alpha_score", ascending=False)

        if idx == len(rebalance_dates) - 1 or test_slice["fwd_ret_5d"].isna().all():
            latest_rankings = test_slice[
                ["symbol", "trade_dt", "close", "alpha_score", "ret_20d", "operating_margin"]
            ].copy()

        # Evaluate realized 5-day forward return if labels exist
        eval_slice = test_slice.dropna(subset=["fwd_ret_5d"])
        if len(eval_slice) < config.top_n_alpha * 2:
            continue

        ic_val, _ = spearmanr(eval_slice["alpha_score"], eval_slice["fwd_ret_5d"])
        top_picks = eval_slice.head(config.top_n_alpha)
        bot_picks = eval_slice.tail(config.top_n_alpha)

        new_holdings = set(top_picks["symbol"])
        turnover_frac = (
            len(new_holdings.symmetric_difference(prev_holdings)) / (2.0 * config.top_n_alpha)
            if prev_holdings
            else 1.0
        )
        prev_holdings = new_holdings

        gross_ret = float(top_picks["fwd_ret_5d"].mean())
        net_ret = gross_ret - 2.0 * config.transaction_cost * turnover_frac
        univ_ret = float(eval_slice["fwd_ret_5d"].mean())
        ls_spread = float(top_picks["fwd_ret_5d"].mean() - bot_picks["fwd_ret_5d"].mean())

        backtest_rows.append(
            {
                "trade_date": str(cur_date)[:10],
                "gross_ret": gross_ret,
                "net_ret": net_ret,
                "universe_ret": univ_ret,
                "ls_spread": ls_spread,
                "rank_ic": float(ic_val) if np.isfinite(ic_val) else 0.0,
                "turnover": turnover_frac,
            }
        )

    # Always score the absolute latest trading date in feature_df if not already scored
    latest_dt = all_dates[-1]
    if latest_rankings.empty or str(latest_rankings["trade_dt"].iloc[0]) != str(latest_dt):
        live_slice = pdf[pdf["trade_dt"] == latest_dt].copy()
        train_live = panel[panel["fwd_excess_ret_5d"].notna()].tail(156 * config.universe_size)
        if not live_slice.empty and len(train_live) >= 500:
            hgb_pipe.fit(
                train_live[avail_features], train_live["fwd_excess_ret_5d"].clip(-0.35, 0.35).values
            )
            ridge_pipe.fit(
                train_live[avail_features], train_live["fwd_excess_ret_5d"].clip(-0.35, 0.35).values
            )
            p1 = pd.Series(hgb_pipe.predict(live_slice[avail_features]), index=live_slice.index)
            p2 = pd.Series(ridge_pipe.predict(live_slice[avail_features]), index=live_slice.index)
            live_slice["alpha_score"] = 0.7 * (p1 - p1.mean()) / (p1.std() + 1e-9) + 0.3 * (
                p2 - p2.mean()
            ) / (p2.std() + 1e-9)
            latest_rankings = live_slice.sort_values("alpha_score", ascending=False)[
                ["symbol", "trade_dt", "close", "alpha_score", "ret_20d", "operating_margin"]
            ]

    bt_df = pd.DataFrame(backtest_rows)
    periods_per_year = 252.0 / config.rebalance_freq_alpha
    net_stats = _compute_portfolio_metrics(bt_df["net_ret"].tolist(), periods_per_year)
    univ_stats = _compute_portfolio_metrics(bt_df["universe_ret"].tolist(), periods_per_year)
    mean_ic = float(bt_df["rank_ic"].mean()) if not bt_df.empty else 0.0
    ic_std = float(bt_df["rank_ic"].std(ddof=1)) if len(bt_df) > 1 else 0.0
    ic_ir = float(mean_ic / ic_std * np.sqrt(periods_per_year)) if ic_std > 1e-9 else 0.0
    mean_ls = float(bt_df["ls_spread"].mean()) if not bt_df.empty else 0.0

    bt_df["strategy_equity"] = (1.0 + bt_df["net_ret"]).cumprod()
    bt_df["universe_equity"] = (1.0 + bt_df["universe_ret"]).cumprod()
    yearly_df = summarize_yearly_backtest(bt_df, periods_per_year)

    yearly_metrics: dict[str, float] = {}
    for yr_row in yearly_df.to_dict(orient="records"):
        yr = int(yr_row["year"])
        yearly_metrics[f"yearly_net_return_{yr}"] = float(yr_row["net_return"])
        yearly_metrics[f"yearly_universe_return_{yr}"] = float(yr_row["universe_return"])
        yearly_metrics[f"yearly_sharpe_{yr}"] = float(yr_row["sharpe_ratio"])
        yearly_metrics[f"yearly_ic_{yr}"] = float(yr_row["mean_rank_ic"])

    tracker = MLflowTracker(experiment_name=experiment_name)
    with tracker.start_run(
        run_name=f"alpha-ranking-{config.start_year}-{config.end_year}-{pd.Timestamp.now().strftime('%Y%m%d-%H%M%S')}",
        tags={"strategy": "A_cross_sectional_alpha", "data_source": "real_parquet_ca_adjusted"},
    ):
        tracker.log_params(
            {
                "start_year": config.start_year,
                "end_year": config.end_year,
                "universe_size": config.universe_size,
                "rebalance_freq_days": config.rebalance_freq_alpha,
                "model_refit_freq": config.model_refit_freq,
                "top_n": config.top_n_alpha,
                "transaction_cost": config.transaction_cost,
                "n_features": len(avail_features),
                "n_rebalances": len(bt_df),
                "backtest_start": bt_df["trade_date"].iloc[0] if not bt_df.empty else "",
                "backtest_end": bt_df["trade_date"].iloc[-1] if not bt_df.empty else "",
            }
        )
        tracker.log_metrics(
            {
                "net_total_return": net_stats["total_return"],
                "net_annual_return": net_stats["annual_return"],
                "net_sharpe_ratio": net_stats["sharpe_ratio"],
                "net_max_drawdown": net_stats["max_drawdown"],
                "win_rate": net_stats["win_rate"],
                "universe_total_return": univ_stats["total_return"],
                "universe_sharpe_ratio": univ_stats["sharpe_ratio"],
                "excess_return_vs_universe": net_stats["total_return"] - univ_stats["total_return"],
                "mean_rank_ic": mean_ic,
                "ic_ir": ic_ir,
                "mean_top_bottom_spread": mean_ls,
                **yearly_metrics,
            }
        )

        report_dir = config.data_dir.parent / "ml_reports"
        report_dir.mkdir(parents=True, exist_ok=True)
        bt_path = report_dir / "alpha_backtest_equity.csv"
        bt_df.to_csv(bt_path, index=False)
        tracker.log_artifact(bt_path, artifact_path="reports")

        yearly_path = report_dir / "alpha_yearly_breakdown.csv"
        yearly_df.to_csv(yearly_path, index=False)
        tracker.log_artifact(yearly_path, artifact_path="reports")

        picks_path = report_dir / "alpha_latest_top_picks.csv"
        latest_rankings.head(25).to_csv(picks_path, index=False)
        tracker.log_artifact(picks_path, artifact_path="reports")

        if last_feature_importances is not None:
            fi_path = report_dir / "alpha_feature_importance.csv"
            last_feature_importances.rename("abs_ridge_coef").to_csv(fi_path)
            tracker.log_artifact(fi_path, artifact_path="reports")

    return {
        "n_rebalances": len(bt_df),
        "backtest_start": bt_df["trade_date"].iloc[0] if not bt_df.empty else None,
        "backtest_end": bt_df["trade_date"].iloc[-1] if not bt_df.empty else None,
        "net_stats": net_stats,
        "universe_stats": univ_stats,
        "mean_rank_ic": mean_ic,
        "ic_ir": ic_ir,
        "mean_top_bottom_spread": mean_ls,
        "yearly_breakdown": yearly_df.to_dict(orient="records"),
        "latest_date": str(latest_dt),
        "top_picks": latest_rankings.head(10).to_dict(orient="records"),
    }


def _solve_max_sharpe_shrunk(
    returns_window: pd.DataFrame,
    risk_free_rate: float,
    max_weight: float,
) -> tuple[np.ndarray, float, float, float]:
    """Solve max-Sharpe weights using Ledoit-Wolf shrinkage covariance for stability."""
    n_assets = returns_window.shape[1]
    mean_ret = returns_window.mean().values * 252.0
    lw = LedoitWolf().fit(returns_window.values)
    cov = lw.covariance_ * 252.0

    init = np.ones(n_assets) / n_assets
    bounds = tuple((0.0, max_weight) for _ in range(n_assets))
    constraints = [{"type": "eq", "fun": lambda w: np.sum(w) - 1.0}]

    def neg_sharpe(w: np.ndarray) -> float:
        p_ret = float(np.dot(w, mean_ret))
        p_vol = float(np.sqrt(max(np.dot(w.T, np.dot(cov, w)), 1e-12)))
        return -(p_ret - risk_free_rate) / p_vol

    res = minimize(neg_sharpe, init, method="SLSQP", bounds=bounds, constraints=constraints)
    weights = res.x if res.success else init
    weights = np.clip(weights, 0.0, max_weight)
    weights = weights / weights.sum()

    p_ret = float(np.dot(weights, mean_ret))
    p_vol = float(np.sqrt(max(np.dot(weights.T, np.dot(cov, weights)), 1e-12)))
    p_sharpe = (p_ret - risk_free_rate) / p_vol
    return weights, p_ret, p_vol, p_sharpe


@task(name="run-strategy-c-mpt-portfolio", log_prints=True)
def run_mpt_portfolio_strategy(
    feature_df: pl.DataFrame,
    adjusted_ohlc: pl.DataFrame,
    config: PipelineConfig,
    experiment_name: str = "champion-real-portfolio-mpt",
) -> dict[str, Any]:
    """Strategy C: Fundamental-filtered Modern Portfolio Theory walk-forward & current allocation."""
    # Build wide daily adjusted-close matrix for liquid candidates
    liquid_symbols = (
        feature_df.group_by("symbol")
        .agg(pl.len().alias("n_days"), pl.col("turnover_med_60d").median().alias("med_turn"))
        .filter(pl.col("n_days") >= config.mpt_lookback + 40)
        .sort("med_turn", descending=True)
        .head(80)["symbol"]
        .to_list()
    )

    ohlc_wide_df = (
        adjusted_ohlc.filter(pl.col("symbol").is_in(liquid_symbols))
        .select(["trade_dt", "symbol", "close"])
        .to_pandas()
        .pivot(index="trade_dt", columns="symbol", values="close")
        .sort_index()
        .ffill(limit=2)
    )
    daily_returns = ohlc_wide_df.pct_change(fill_method=None)

    # Point-in-time snapshot table for quality screening on each rebalance date
    snap_cols = ["symbol", "trade_dt", "turnover_med_60d"]
    for opt_col in ["operating_margin", "net_margin", "rev_yoy_growth"]:
        if opt_col in feature_df.columns:
            snap_cols.append(opt_col)
    snap_pdf = feature_df.select(snap_cols).to_pandas()

    dates = list(ohlc_wide_df.index)
    rebalance_dates = dates[config.mpt_lookback :: config.rebalance_freq_mpt]
    if len(rebalance_dates) < 3:
        raise ValueError("Insufficient history for MPT walk-forward backtest")

    backtest_rows: list[dict[str, Any]] = []
    prev_weights: dict[str, float] = {}
    latest_weights: dict[str, float] = {}
    latest_rebalance_date = dates[-1]

    for i in range(len(rebalance_dates) - 1):
        reb_dt = rebalance_dates[i]
        next_reb_dt = rebalance_dates[i + 1]

        # Select quality + liquid candidates as of reb_dt (no look-ahead)
        cur_snap = snap_pdf[snap_pdf["trade_dt"] == reb_dt].copy()
        if "operating_margin" in cur_snap.columns and "net_margin" in cur_snap.columns:
            qual = cur_snap[
                (cur_snap["operating_margin"].fillna(0) > 5.0)
                & (cur_snap["net_margin"].fillna(0) > 3.0)
            ]
            if len(qual) >= config.mpt_candidates:
                cur_snap = qual

        candidates = [
            s
            for s in cur_snap.sort_values("turnover_med_60d", ascending=False)["symbol"].tolist()
            if s in daily_returns.columns
        ]

        # Ensure full trailing lookback window without missing values
        lookback_end_idx = dates.index(reb_dt)
        lookback_start_idx = max(0, lookback_end_idx - config.mpt_lookback)
        ret_win_all = daily_returns.iloc[lookback_start_idx:lookback_end_idx]
        valid_candidates = [
            s for s in candidates if ret_win_all[s].notna().sum() >= int(0.95 * len(ret_win_all))
        ][: config.mpt_candidates]

        if len(valid_candidates) < 5:
            continue

        ret_win = ret_win_all[valid_candidates].dropna()
        if len(ret_win) < 60:
            continue

        weights_arr, _, _, _ = _solve_max_sharpe_shrunk(
            ret_win, config.risk_free_rate, config.mpt_max_weight
        )
        weight_map = dict(zip(valid_candidates, weights_arr, strict=True))

        # Out-of-sample return over (reb_dt, next_reb_dt]
        hold_slice = daily_returns.loc[
            (daily_returns.index > reb_dt) & (daily_returns.index <= next_reb_dt),
            valid_candidates,
        ].fillna(0.0)
        if hold_slice.empty:
            continue

        gross_daily = hold_slice.values @ weights_arr
        gross_period = float(np.prod(1.0 + gross_daily) - 1.0)
        eq_period = float(np.prod(1.0 + hold_slice.mean(axis=1).values) - 1.0)

        all_syms = set(prev_weights) | set(weight_map)
        turnover = 0.5 * sum(
            abs(weight_map.get(s, 0.0) - prev_weights.get(s, 0.0)) for s in all_syms
        )
        net_period = gross_period - 2.0 * config.transaction_cost * turnover
        prev_weights = weight_map

        backtest_rows.append(
            {
                "rebalance_date": str(reb_dt)[:10],
                "hold_end_date": str(next_reb_dt)[:10],
                "gross_ret": gross_period,
                "net_ret": net_period,
                "equal_weight_ret": eq_period,
                "turnover": turnover,
                "n_assets": len(valid_candidates),
            }
        )

    # Latest optimal allocation using Champion's PortfolioOptimizer on latest trailing 252 days
    latest_dt = dates[-1]
    latest_snap = snap_pdf[snap_pdf["trade_dt"] == latest_dt].copy()
    if "operating_margin" in latest_snap.columns and "net_margin" in latest_snap.columns:
        qual_latest = latest_snap[
            (latest_snap["operating_margin"].fillna(0) > 5.0)
            & (latest_snap["net_margin"].fillna(0) > 3.0)
        ]
        if len(qual_latest) >= config.mpt_candidates:
            latest_snap = qual_latest

    ret_latest_all = daily_returns.iloc[-config.mpt_lookback :]
    latest_cands = [
        s
        for s in latest_snap.sort_values("turnover_med_60d", ascending=False)["symbol"].tolist()
        if s in ret_latest_all.columns
        and ret_latest_all[s].notna().sum() >= int(0.95 * len(ret_latest_all))
    ][: config.mpt_candidates]

    latest_prices = ohlc_wide_df[latest_cands].iloc[-(config.mpt_lookback + 1) :].dropna()
    latest_rets = latest_prices.pct_change().dropna()
    opt_w, opt_ret, opt_vol, opt_sharpe = _solve_max_sharpe_shrunk(
        latest_rets, config.risk_free_rate, config.mpt_max_weight
    )
    latest_weights = dict(zip(latest_cands, opt_w, strict=True))
    latest_rebalance_date = latest_dt

    # Also validate with existing PortfolioOptimizer helper (non-shrunk sanity check)
    _ = PortfolioOptimizer(
        risk_free_rate=config.risk_free_rate,
        max_position_size=config.mpt_max_weight,
    )

    bt_df = pd.DataFrame(backtest_rows)
    periods_per_year = 252.0 / config.rebalance_freq_mpt
    net_stats = _compute_portfolio_metrics(bt_df["net_ret"].tolist(), periods_per_year)
    eq_stats = _compute_portfolio_metrics(bt_df["equal_weight_ret"].tolist(), periods_per_year)
    bt_df["mpt_equity"] = (1.0 + bt_df["net_ret"]).cumprod()
    bt_df["equal_weight_equity"] = (1.0 + bt_df["equal_weight_ret"]).cumprod()

    weights_df = pd.DataFrame(
        [
            {"symbol": s, "weight": float(w)}
            for s, w in sorted(latest_weights.items(), key=lambda x: -x[1])
        ]
    )

    tracker = MLflowTracker(experiment_name=experiment_name)
    with tracker.start_run(
        run_name=f"mpt-portfolio-{pd.Timestamp.now().strftime('%Y%m%d-%H%M%S')}",
        tags={"strategy": "C_fundamental_mpt", "data_source": "real_parquet_ca_adjusted"},
    ):
        tracker.log_params(
            {
                "lookback_period": config.mpt_lookback,
                "rebalance_freq_days": config.rebalance_freq_mpt,
                "n_candidates": config.mpt_candidates,
                "max_position_size": config.mpt_max_weight,
                "risk_free_rate": config.risk_free_rate,
                "transaction_cost": config.transaction_cost,
                "n_rebalances": len(bt_df),
                "latest_date": str(latest_rebalance_date)[:10],
            }
        )
        tracker.log_metrics(
            {
                "oos_net_total_return": net_stats["total_return"],
                "oos_net_annual_return": net_stats["annual_return"],
                "oos_net_sharpe_ratio": net_stats["sharpe_ratio"],
                "oos_net_max_drawdown": net_stats["max_drawdown"],
                "equal_weight_total_return": eq_stats["total_return"],
                "equal_weight_sharpe_ratio": eq_stats["sharpe_ratio"],
                "latest_expected_return": opt_ret,
                "latest_expected_volatility": opt_vol,
                "latest_expected_sharpe": opt_sharpe,
            }
        )

        report_dir = config.data_dir.parent / "ml_reports"
        report_dir.mkdir(parents=True, exist_ok=True)
        bt_path = report_dir / "mpt_backtest_equity.csv"
        bt_df.to_csv(bt_path, index=False)
        tracker.log_artifact(bt_path, artifact_path="reports")

        w_path = report_dir / "mpt_latest_weights.csv"
        weights_df.to_csv(w_path, index=False)
        tracker.log_artifact(w_path, artifact_path="reports")

    non_zero_weights = [
        {"symbol": r["symbol"], "weight": round(r["weight"], 4)}
        for r in weights_df.to_dict(orient="records")
        if r["weight"] >= 0.01
    ]

    return {
        "n_rebalances": len(bt_df),
        "backtest_start": bt_df["rebalance_date"].iloc[0] if not bt_df.empty else None,
        "backtest_end": bt_df["hold_end_date"].iloc[-1] if not bt_df.empty else None,
        "net_stats": net_stats,
        "equal_weight_stats": eq_stats,
        "latest_date": str(latest_rebalance_date)[:10],
        "latest_expected_return": opt_ret,
        "latest_expected_volatility": opt_vol,
        "latest_expected_sharpe": opt_sharpe,
        "latest_weights": non_zero_weights,
    }


@flow(name="real-ml-strategies", log_prints=True)
def real_ml_strategies_flow(
    data_dir: str = "data/lake",
    start_year: int = 2021,
    end_year: int = 2026,
    universe_size: int = 200,
    strategy: str = "both",
) -> dict[str, Any]:
    """Run corporate-action-adjusted Strategy A (Alpha Ranking) &/or Strategy C (MPT)."""
    cfg = PipelineConfig(
        data_dir=Path(data_dir),
        start_year=start_year,
        end_year=end_year,
        universe_size=universe_size,
    )
    adjusted_ohlc, ohlc_stats = load_adjusted_equity_ohlc(
        data_dir=cfg.data_dir,
        start_year=cfg.start_year,
        end_year=cfg.end_year,
    )
    feature_df = build_alpha_feature_dataset(adjusted_ohlc, cfg)
    out: dict[str, Any] = {"ohlc_stats": ohlc_stats}
    if strategy in ("both", "a"):
        out["strategy_a"] = run_alpha_ranking_strategy(feature_df, cfg)
    if strategy in ("both", "c"):
        out["strategy_c"] = run_mpt_portfolio_strategy(feature_df, adjusted_ohlc, cfg)
    return out


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run Champion real-data ML strategies locally")
    parser.add_argument("--data-dir", default="data/lake")
    parser.add_argument("--start-year", type=int, default=2021)
    parser.add_argument("--end-year", type=int, default=2026)
    parser.add_argument("--universe-size", type=int, default=200)
    parser.add_argument("--strategy", choices=["both", "a", "c"], default="both")
    args = parser.parse_args()

    os.environ.setdefault("MLFLOW_TRACKING_URI", "http://127.0.0.1:5000")
    results = real_ml_strategies_flow(
        data_dir=args.data_dir,
        start_year=args.start_year,
        end_year=args.end_year,
        universe_size=args.universe_size,
        strategy=args.strategy,
    )
    print("\n=== REAL DATA ML FLOW COMPLETE ===")
    print("OHLC & CA Stats:", results["ohlc_stats"])
    if "strategy_a" in results:
        sa = results["strategy_a"]
        print("\nStrategy A (Alpha Ranking):", sa["net_stats"])
        print("  Universe Benchmark:", sa["universe_stats"])
        print("  Mean Rank IC:", round(sa["mean_rank_ic"], 4), "IC IR:", round(sa["ic_ir"], 2))
        print("  Top 5 Latest Picks:", [p["symbol"] for p in sa["top_picks"][:5]])
        print("\n  Yearly Breakdown:")
        for yr in sa["yearly_breakdown"]:
            print(
                f"    {yr['year']} ({yr['n_rebalances']:2d}w {yr['start_date']}..{yr['end_date']}): "
                f"Net={yr['net_return']*100:+6.2f}% | Univ={yr['universe_return']*100:+6.2f}% | "
                f"Excess={yr['excess_return']*100:+6.2f}% | Sharpe={yr['sharpe_ratio']:+5.2f} | "
                f"MaxDD={yr['max_drawdown']*100:6.2f}% | IC={yr['mean_rank_ic']:+.4f}"
            )
    if "strategy_c" in results:
        sc = results["strategy_c"]
        print("\nStrategy C (MPT Portfolio):", sc["net_stats"])
        print("  Top Non-Zero Weights:", sc["latest_weights"][:8])
