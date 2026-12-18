"""Factor-screen backtest on the ``bt`` portfolio engine.

Rules that keep the result honest:

* Signals use only data available at the rebalance close (see ``panel``).
* Orders fill on the *next* trading day's close, not the signal day's.
* Costs are Indian delivery costs (``costs.IndiaDeliveryCosts``), charged per
  order in whole shares.
* The comparison is an equal-weight basket of the same eligible universe, so
  the difference isolates the value of the ranking, not of owning equities.
* Returns are price returns on split/bonus-adjusted prices. Dividends are not
  included, which understates all of them by roughly the dividend yield.
"""

from __future__ import annotations

import math
from dataclasses import asdict, dataclass, field
from datetime import date
from typing import Any

import bt
import numpy as np
import pandas as pd
import polars as pl

from champion.backtest.costs import IndiaDeliveryCosts

STYLES = {
    "blend": "blend_score",
    "quality": "quality_score",
    "value": "value_score",
    "momentum": "momentum_score",
    "ml_alpha": "ml_alpha_score",
}
TRADING_DAYS = 252


@dataclass(frozen=True)
class StrategyConfig:
    style: str = "blend"
    top_n: int = 20
    start: date = date(2017, 1, 1)
    end: date = date(2026, 12, 16)
    every_months: int = 1
    initial_capital: float = 10_000_000.0
    risk_free_rate: float = 0.06
    exclude_suspect_prices: bool = True
    above_sma_200: bool = False
    hold_buffer: float = 1.0

    def validate(self) -> None:
        if self.style not in STYLES:
            raise ValueError(f"style must be one of {sorted(STYLES)}")
        if not 3 <= self.top_n <= 200:
            raise ValueError("top_n must be between 3 and 200")
        if self.start >= self.end:
            raise ValueError("start must precede end")
        if self.every_months not in (1, 2, 3, 6, 12):
            raise ValueError("every_months must be one of 1, 2, 3, 6, 12")
        if self.hold_buffer < 1.0 or self.hold_buffer > 5.0:
            raise ValueError("hold_buffer must be between 1.0 and 5.0")


@dataclass
class BacktestResult:
    config: StrategyConfig
    stats: dict[str, float]
    equity: pd.DataFrame  # columns: strategy, strategy_gross, benchmark (rebased to 100)
    picks: pl.DataFrame  # as_of, effective_date, symbol, rank, score
    transactions: pd.DataFrame
    notes: list[str] = field(default_factory=list)
    yearly: pd.DataFrame = field(default_factory=pd.DataFrame)

    def config_dict(self) -> dict[str, Any]:
        return {k: str(v) if isinstance(v, date) else v for k, v in asdict(self.config).items()}


def eligible(history: pl.DataFrame, config: StrategyConfig) -> pl.DataFrame:
    """Rows allowed to be bought on each rebalance date."""
    score = STYLES[config.style]
    out = history.filter(pl.col("in_universe") & pl.col(score).is_not_null())
    if config.exclude_suspect_prices:
        out = out.filter(pl.col("max_1d_move").is_null() | (pl.col("max_1d_move") <= 0.5))
    if config.above_sma_200:
        out = out.filter(pl.col("above_sma_200") == True)  # noqa: E712
    return out


def select_picks(history: pl.DataFrame, config: StrategyConfig) -> pl.DataFrame:
    """Top-N per rebalance date by the style score, with optional rank-buffer hysteresis."""
    score = STYLES[config.style]
    pool = eligible(history, config).sort(["as_of", score, "symbol"], descending=[False, True, False])
    if config.hold_buffer <= 1.0:
        return (
            pool.group_by(["as_of"], maintain_order=True)
            .head(config.top_n)
            .with_columns(pl.col(score).alias("score"))
            .with_columns(
                pl.col("score").rank("ordinal", descending=True).over("as_of").alias("rank")
            )
            .select("as_of", "symbol", "rank", "score")
        )

    max_hold_rank = max(config.top_n, int(round(config.top_n * config.hold_buffer)))
    held_prev: set[str] = set()
    rows: list[dict[str, Any]] = []
    for (as_of,), grp in pool.group_by(["as_of"], maintain_order=True):
        syms = grp["symbol"].to_list()
        scores = grp[score].to_list()
        kept: list[tuple[str, float]] = []
        for idx, (sym, sc) in enumerate(zip(syms, scores, strict=True)):
            if sym in held_prev and idx < max_hold_rank and len(kept) < config.top_n:
                kept.append((sym, float(sc)))
        kept_set = {s for s, _ in kept}
        for sym, sc in zip(syms, scores, strict=True):
            if len(kept) >= config.top_n:
                break
            if sym not in kept_set:
                kept.append((sym, float(sc)))
                kept_set.add(sym)
        # Re-order selected portfolio by score descending (ties by symbol) for stable ranking
        kept.sort(key=lambda item: (-item[1], item[0]))
        held_prev = kept_set
        for rank_idx, (sym, sc) in enumerate(kept, start=1):
            rows.append({"as_of": as_of, "symbol": sym, "rank": rank_idx, "score": sc})

    if not rows:
        return pl.DataFrame(
            schema={"as_of": pl.Date, "symbol": pl.String, "rank": pl.UInt32, "score": pl.Float64}
        )
    return pl.DataFrame(rows).with_columns(
        pl.col("as_of").cast(pl.Date),
        pl.col("rank").cast(pl.UInt32),
        pl.col("score").cast(pl.Float64),
    )


def to_effective_dates(as_of_dates: list[date], trade_dates: list[date]) -> dict[date, date]:
    """Map each signal date to the next trading day (orders fill after the signal close)."""
    from bisect import bisect_right

    mapping = {}
    for d in as_of_dates:
        i = bisect_right(trade_dates, d)
        if i < len(trade_dates):
            mapping[d] = trade_dates[i]
    return mapping


def _weights_table(
    picks: pl.DataFrame, effective: dict[date, date], columns: list[str]
) -> pd.DataFrame:
    rows: dict[pd.Timestamp, dict[str, float]] = {}
    for as_of, group in picks.group_by(["as_of"]):
        key = as_of[0] if isinstance(as_of, tuple) else as_of
        if key not in effective:
            continue
        symbols = group["symbol"].to_list()
        rows[pd.Timestamp(effective[key])] = {s: 1.0 / len(symbols) for s in symbols}
    table = (
        pd.DataFrame.from_dict(rows, orient="index")
        .reindex(columns=columns)
        .fillna(0.0)
        .sort_index()
    )
    return table


def _universe_weights(
    history: pl.DataFrame, config: StrategyConfig, effective: dict[date, date], columns: list[str]
) -> pd.DataFrame:
    score = STYLES[config.style]
    pool = eligible(history, config).select("as_of", "symbol", pl.col(score).alias("score"))
    return _weights_table(pool.with_columns(pl.lit(0).alias("rank")), effective, columns)


def _run(
    name: str,
    weights: pd.DataFrame,
    prices: pd.DataFrame,
    capital: float,
    commissions,
    integer: bool,
) -> tuple[pd.Series, pd.DataFrame | None]:
    strategy = bt.Strategy(name, [bt.algos.WeighTarget(weights), bt.algos.Rebalance()])
    test = bt.Backtest(
        strategy,
        prices,
        name=name,
        initial_capital=capital,
        commissions=commissions,
        integer_positions=integer,
        progress_bar=False,
    )
    result = bt.run(test)
    return result.prices[name], result.get_transactions() if commissions is not None else None


def performance_stats(
    equity: pd.Series, risk_free: float, periods: int = TRADING_DAYS
) -> dict[str, float]:
    """Standard return/risk statistics from a daily equity series (any starting level)."""
    equity = equity.dropna()
    returns = equity.pct_change().dropna()
    years = max((equity.index[-1] - equity.index[0]).days / 365.25, 1e-9)
    total = float(equity.iloc[-1] / equity.iloc[0] - 1)
    cagr = float((equity.iloc[-1] / equity.iloc[0]) ** (1 / years) - 1)
    vol = float(returns.std(ddof=1) * math.sqrt(periods)) if len(returns) > 1 else float("nan")
    excess = returns - risk_free / periods
    sharpe = (
        float(excess.mean() / returns.std(ddof=1) * math.sqrt(periods))
        if returns.std(ddof=1) > 0
        else float("nan")
    )
    drawdown = equity / equity.cummax() - 1
    return {
        "total_return": total,
        "cagr": cagr,
        "volatility": vol,
        "sharpe": sharpe,
        "max_drawdown": float(drawdown.min()),
        "calmar": float(cagr / abs(drawdown.min())) if drawdown.min() < 0 else float("nan"),
        "years": float(years),
    }


def monthly_hit_rate(strategy: pd.Series, benchmark: pd.Series) -> float:
    """Share of calendar months in which the strategy beat the benchmark."""
    s = strategy.resample("ME").last().pct_change().dropna()
    b = benchmark.resample("ME").last().pct_change().dropna()
    both = pd.concat([s, b], axis=1, join="inner").dropna()
    return float((both.iloc[:, 0] > both.iloc[:, 1]).mean()) if len(both) else float("nan")


def average_turnover(picks: pl.DataFrame) -> float:
    """Mean one-way turnover per rebalance (share of the book replaced)."""
    prev: set[str] | None = None
    values = []
    for _, group in picks.sort("as_of").group_by(["as_of"], maintain_order=True):
        current = set(group["symbol"].to_list())
        if prev is not None:
            values.append(1 - len(current & prev) / max(len(current), 1))
        prev = current
    return float(np.mean(values)) if values else float("nan")


def yearly_returns(equity: pd.DataFrame) -> pd.DataFrame:
    """Calendar-year return of each series (first and last years are partial)."""
    year_end = equity.resample("YE").last()
    start = equity.iloc[[0]].copy()
    levels = pd.concat([start, year_end])
    levels = levels[~levels.index.duplicated(keep="last")]
    out = levels.pct_change().dropna()
    out.index = [d.year for d in out.index]
    return out


def random_baseline(
    history: pl.DataFrame,
    adjusted_prices: pd.DataFrame,
    config: StrategyConfig,
    picks: pl.DataFrame,
    effective: dict[date, date],
    draws: int = 400,
    seed: int = 7,
) -> dict[str, float]:
    """Is the screen better than picking the same number of eligible stocks at random?

    Both sides use the same gross, equal-weight, period-return arithmetic (no costs,
    no share rounding) so the comparison isolates stock selection. Returns the
    strategy's CAGR on that arithmetic, the random distribution, and the share of
    random portfolios the strategy beats.
    """
    rng = np.random.default_rng(seed)
    pool = eligible(history, config)
    as_ofs = sorted(effective)
    stamps = [pd.Timestamp(effective[d]) for d in as_ofs] + [adjusted_prices.index[-1]]
    prices = adjusted_prices.ffill(limit=30)
    levels = prices.reindex(stamps, method="ffill")
    period_ret = (levels.iloc[1:].to_numpy() / levels.iloc[:-1].to_numpy()) - 1.0
    columns = {c: i for i, c in enumerate(prices.columns)}
    strategy_by_date = {
        k[0] if isinstance(k, tuple) else k: g["symbol"].to_list()
        for k, g in picks.group_by(["as_of"])
    }
    years = max((stamps[-1] - stamps[0]).days / 365.25, 1e-9)

    def cagr(returns: list[float]) -> float:
        growth = float(np.prod([1 + r for r in returns]))
        return growth ** (1 / years) - 1 if growth > 0 else -1.0

    def mean_return(symbols: list[str], k: int) -> float:
        idx = [columns[s] for s in symbols if s in columns]
        values = period_ret[k, idx] if idx else np.array([])
        values = values[np.isfinite(values)]
        return float(values.mean()) if len(values) else 0.0

    pools = {}
    for k, d in enumerate(as_ofs):
        names = [s for s in pool.filter(pl.col("as_of") == d)["symbol"].to_list() if s in columns]
        pools[k] = names
    actual = cagr([mean_return(strategy_by_date.get(d, []), k) for k, d in enumerate(as_ofs)])
    simulated = np.empty(draws)
    for i in range(draws):
        rets = []
        for k in range(len(as_ofs)):
            names = pools[k]
            n = min(config.top_n, len(names))
            chosen = list(rng.choice(names, size=n, replace=False)) if n else []
            rets.append(mean_return(chosen, k))
        simulated[i] = cagr(rets)
    return {
        "random_median_cagr": float(np.median(simulated)),
        "random_p05_cagr": float(np.percentile(simulated, 5)),
        "random_p95_cagr": float(np.percentile(simulated, 95)),
        "strategy_cagr_same_arithmetic": actual,
        "beats_random_share": float((simulated < actual).mean()),
    }


def run_backtest(
    history: pl.DataFrame,
    adjusted_prices: pd.DataFrame,
    config: StrategyConfig,
    costs: IndiaDeliveryCosts | None = None,
    baseline_draws: int = 400,
) -> BacktestResult:
    config.validate()
    costs = costs or IndiaDeliveryCosts()
    history = history.filter((pl.col("as_of") >= config.start) & (pl.col("as_of") <= config.end))
    if history.is_empty():
        raise ValueError("no factor history inside the requested window")
    if config.style == "ml_alpha" and "ml_alpha_score" not in history.columns:
        from champion.backtest.ml_model import score_walk_forward

        history, _, _ = score_walk_forward(history, adjusted_prices)
    picks = select_picks(history, config)
    if picks.is_empty():
        raise ValueError("no eligible stocks on any rebalance date")

    trade_dates = [d.date() for d in adjusted_prices.index]
    as_of_dates = sorted(set(picks["as_of"].to_list()))
    effective = to_effective_dates(as_of_dates, trade_dates)
    picks = picks.filter(pl.col("as_of").is_in(list(effective)))
    first_effective = min(effective.values())
    held = sorted(set(picks["symbol"].to_list()))

    window = adjusted_prices.loc[pd.Timestamp(first_effective) - pd.Timedelta(days=5) :]
    window = window.loc[: pd.Timestamp(config.end)]
    prices = window[held].ffill(limit=30).dropna(how="all")
    w_strategy = _weights_table(picks, effective, list(prices.columns))

    universe_symbols = sorted(
        set(eligible(history, config)["symbol"].to_list()) & set(window.columns)
    )
    bench_prices = window[universe_symbols].ffill(limit=30).dropna(how="all")
    w_bench = _universe_weights(history, config, effective, list(bench_prices.columns))

    net, transactions = _run(
        "strategy", w_strategy, prices, config.initial_capital, lambda q, p: costs.fee(q, p), True
    )
    gross, _ = _run("strategy_gross", w_strategy, prices, config.initial_capital, None, True)
    bench, _ = _run("benchmark", w_bench, bench_prices, config.initial_capital, None, False)
    equity = pd.concat(
        [net, gross, bench], axis=1, keys=["strategy", "strategy_gross", "benchmark"]
    ).dropna()

    rf = config.risk_free_rate
    s, g, b = (
        performance_stats(equity[c], rf) for c in ("strategy", "strategy_gross", "benchmark")
    )
    fees = (
        float(
            sum(
                costs.fee(q, p)
                for q, p in zip(transactions["quantity"], transactions["price"], strict=True)
            )
        )
        if transactions is not None and len(transactions)
        else 0.0
    )
    stats = {f"{k}": v for k, v in s.items()}
    stats.update(
        {
            f"gross_{k}": v
            for k, v in g.items()
            if k in ("total_return", "cagr", "sharpe", "max_drawdown")
        }
    )
    stats.update(
        {
            f"benchmark_{k}": v
            for k, v in b.items()
            if k in ("total_return", "cagr", "volatility", "sharpe", "max_drawdown")
        }
    )
    stats.update(
        excess_cagr=s["cagr"] - b["cagr"],
        cost_drag_cagr=g["cagr"] - s["cagr"],
        monthly_hit_rate=monthly_hit_rate(equity["strategy"], equity["benchmark"]),
        avg_turnover=average_turnover(picks),
        rebalances=float(len(effective)),
        avg_eligible=float(eligible(history, config).group_by("as_of").len()["len"].mean()),
        total_fees_inr=fees,
        fees_pct_of_capital=fees / config.initial_capital,
        distinct_names_held=float(len(held)),
    )
    if baseline_draws > 0:
        clipped_prices = adjusted_prices.loc[: pd.Timestamp(config.end)]
        stats.update(
            random_baseline(
                history, clipped_prices, config, picks, effective, draws=baseline_draws
            )
        )
    notes = [
        "Price returns on split/bonus-adjusted prices; dividends excluded (understates all series).",
        "Orders fill at the next trading day's close after each signal date.",
        "Benchmark is an equal-weight basket of the same eligible universe, gross of costs.",
        "Demergers/mergers are not price-adjusted; names with a >50% one-day move are excluded.",
    ]
    result = BacktestResult(
        config,
        stats,
        equity,
        picks,
        transactions if transactions is not None else pd.DataFrame(),
        notes,
    )
    result.yearly = yearly_returns(equity)
    return result
