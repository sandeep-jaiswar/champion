"""Synthetic market shared by the backtest tests (not a test module)."""

from datetime import date, timedelta

import numpy as np
import pandas as pd
import polars as pl
from champion.backtest.engine import StrategyConfig
from champion.backtest.panel import month_end_dates


def _bdays(start: date, n: int) -> list[date]:
    out, d = [], start
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d)
        d += timedelta(days=1)
    return out


def _world(informative: bool, seed: int = 1, n_days: int = 520, n_syms: int = 30):
    """A market where each stock has a fixed monthly drift; the score either reveals it or is noise."""
    rng = np.random.default_rng(seed)
    days = _bdays(date(2024, 1, 1), n_days)
    drift = np.linspace(-0.0008, 0.0012, n_syms)  # daily drift, best stock is last
    rets = rng.normal(0, 0.008, (n_days, n_syms)) + drift
    prices = pd.DataFrame(
        100 * np.cumprod(1 + rets, axis=0),
        index=pd.to_datetime(days),
        columns=[f"S{i:02d}" for i in range(n_syms)],
    )
    rows = []
    for as_of in month_end_dates(days, date(2024, 6, 1), days[-2]):
        score = (
            np.arange(n_syms, dtype=float) if informative else rng.permutation(n_syms).astype(float)
        )
        for i, s in enumerate(prices.columns):
            rows.append(
                {
                    "as_of": as_of,
                    "symbol": s,
                    "in_universe": True,
                    "blend_score": score[i],
                    "quality_score": score[i],
                    "value_score": score[i],
                    "momentum_score": score[i],
                    "max_1d_move": 0.05,
                    "above_sma_200": True,
                }
            )
    return pl.DataFrame(rows), prices


CFG = StrategyConfig(
    style="blend",
    top_n=5,
    start=date(2024, 6, 1),
    end=date(2025, 12, 31),
    initial_capital=5_000_000,
)
