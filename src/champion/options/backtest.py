"""Honest multi-leg options strategy backtester with daily MTM, TP/SL exits, and Indian F&O costs."""

from __future__ import annotations

import math
from dataclasses import asdict, dataclass, field
from datetime import date
from typing import Any

import numpy as np
import pandas as pd

from champion.options.costs import IndiaOptionsCosts
from champion.options.data import UNDERLYING_SPECS
from champion.options.pricing import (
    STRATEGIES,
    OptionLeg,
    bsm_price,
    build_strategy_legs,
    margin_requirement,
    portfolio_greeks,
    value_legs,
)

TRADING_DAYS = 252

CANDIDATE_STRATEGIES = (
    "BULL_CALL_SPREAD",
    "BULL_PUT_SPREAD",
    "BEAR_PUT_SPREAD",
    "BEAR_CALL_SPREAD",
    "IRON_CONDOR",
    "LONG_STRADDLE",
    "SHORT_STRANGLE",
)

DEFAULT_COLLATERAL_YIELD = 0.055  # conservative 5.5% net T-bill / LiquidBees collateral yield


@dataclass(frozen=True)
class OptionsBacktestConfig:
    """Configuration for fixed-horizon rolling options strategy backtests."""

    symbol: str = "NIFTY"
    strategy: str = "ML_META"  # fixed strategy name from STRATEGIES, or 'ML_META'
    start: date = date(2018, 1, 1)
    end: date = date(2026, 12, 16)
    hold_days: int = 5
    dte_days: int = 21
    initial_capital: float = 2_000_000.0
    risk_budget_pct: float = 0.15
    max_lots: int = 20
    risk_free_rate_fallback: float = 0.065
    take_profit_credit_pct: float | None = 0.50
    stop_loss_credit_mult: float | None = 2.0
    vol_target_annual: float | None = 0.16
    collateral_yield_annual: float = 0.0

    def validate(self) -> None:
        if self.symbol.upper() not in UNDERLYING_SPECS:
            raise ValueError(f"symbol must be one of {sorted(UNDERLYING_SPECS)}")
        if self.strategy != "ML_META" and self.strategy not in STRATEGIES:
            raise ValueError(f"strategy must be 'ML_META' or one of {STRATEGIES}")
        if self.start >= self.end:
            raise ValueError("start must precede end")
        if not 1 <= self.hold_days <= 30:
            raise ValueError("hold_days must be between 1 and 30")
        if self.dte_days < self.hold_days:
            raise ValueError("dte_days must be >= hold_days")
        if not 0.01 <= self.risk_budget_pct <= 1.0:
            raise ValueError("risk_budget_pct must be between 0.01 and 1.0")
        if self.initial_capital <= 0:
            raise ValueError("initial_capital must be positive")


@dataclass
class OptionsBacktestResult:
    """Container for daily equity curve, trade ledger, Greeks, and summary metrics."""

    config: OptionsBacktestConfig
    stats: dict[str, float]
    equity: pd.DataFrame  # index trade_date; columns: strategy, strategy_collateral, spot_benchmark, net_delta, net_vega, net_theta
    trades: pd.DataFrame
    notes: list[str] = field(default_factory=list)

    def config_dict(self) -> dict[str, Any]:
        return {k: str(v) if isinstance(v, date) else v for k, v in asdict(self.config).items()}


def performance_stats(
    equity: pd.Series,
    *,
    risk_free: float = 0.06,
    periods: int = TRADING_DAYS,
) -> dict[str, float]:
    """Compute CAGR, annualized volatility, Sharpe, Sortino, MaxDD, and Calmar."""
    equity = equity.dropna()
    if len(equity) < 2:
        return {
            "total_return": 0.0,
            "cagr": 0.0,
            "volatility": 0.0,
            "sharpe": 0.0,
            "sortino": 0.0,
            "max_drawdown": 0.0,
            "calmar": 0.0,
            "years": 0.0,
        }
    returns = equity.pct_change().dropna()
    years = max((equity.index[-1] - equity.index[0]).days / 365.25, 1e-9)
    total = float(equity.iloc[-1] / equity.iloc[0] - 1.0)
    ratio = max(float(equity.iloc[-1] / equity.iloc[0]), 1e-9)
    cagr = float(ratio ** (1.0 / years) - 1.0)
    std = float(returns.std(ddof=1)) if len(returns) > 1 else 0.0
    vol = std * math.sqrt(periods)
    excess = returns - risk_free / periods
    sharpe = float(excess.mean() / std * math.sqrt(periods)) if std > 1e-12 else 0.0
    downside = returns[returns < 0]
    down_std = float(np.sqrt((downside**2).mean())) if len(downside) > 0 else 0.0
    sortino = float(excess.mean() / down_std * math.sqrt(periods)) if down_std > 1e-12 else 0.0
    drawdown = equity / equity.cummax() - 1.0
    max_dd = float(drawdown.min())
    calmar = float(cagr / abs(max_dd)) if max_dd < -1e-9 else 0.0
    return {
        "total_return": total,
        "cagr": cagr,
        "volatility": vol,
        "sharpe": sharpe,
        "sortino": sortino,
        "max_drawdown": max_dd,
        "calmar": calmar,
        "years": float(years),
    }


def _scaled_budget(
    capital: float,
    risk_budget_pct: float,
    iv_in: float,
    vol_target_annual: float | None,
) -> float:
    if vol_target_annual is None or iv_in <= 0:
        return capital * risk_budget_pct
    scale = float(np.clip(vol_target_annual / max(iv_in, 0.08), 0.50, 1.35))
    return capital * risk_budget_pct * scale


def _check_early_exit(
    *,
    entry_mtm: float,
    pos_mtm: float,
    take_profit_credit_pct: float | None,
    stop_loss_credit_mult: float | None,
) -> str | None:
    """Evaluate credit-spread TP / SL rules on daily MTM close."""
    if entry_mtm >= -1e-6:
        return None
    credit = -entry_mtm
    unrealized = pos_mtm - entry_mtm
    if take_profit_credit_pct is not None and unrealized >= credit * take_profit_credit_pct:
        return "TAKE_PROFIT"
    if stop_loss_credit_mult is not None and unrealized <= -credit * stop_loss_credit_mult:
        return "STOP_LOSS"
    return None


def simulate_single_trade(
    panel: pd.DataFrame,
    signal_idx: int,
    strategy: str,
    *,
    symbol: str,
    hold_days: int,
    dte_days: int,
    costs: IndiaOptionsCosts,
    capital: float,
    risk_budget_pct: float = 0.15,
    max_lots: int = 20,
    take_profit_credit_pct: float | None = 0.50,
    stop_loss_credit_mult: float | None = 2.0,
    vol_target_annual: float | None = 0.16,
) -> dict[str, Any] | None:
    """Simulate one trade signalled at ``signal_idx`` close, entered at ``signal_idx + 1``.

    Honors daily TP/SL exit checks across the holding window so ML payoff labels
    match live backtest execution identically.
    """
    entry_idx = signal_idx + 1
    max_exit_idx = entry_idx + min(hold_days, dte_days)
    if max_exit_idx >= len(panel):
        return None

    spec = UNDERLYING_SPECS[symbol.upper()]
    row_in = panel.iloc[entry_idx]
    spot_in = float(row_in["spot"])
    iv_in = float(row_in["iv_proxy"])
    r_in = float(row_in.get("risk_free_rate", 0.065) or 0.065)

    if not (np.isfinite(spot_in) and np.isfinite(iv_in) and spot_in > 0 and iv_in > 0):
        return None

    t_in = dte_days / 365.0
    if strategy == "NO_TRADE":
        row_out = panel.iloc[max_exit_idx]
        return {
            "signal_date": panel.iloc[signal_idx]["trade_date"],
            "entry_date": row_in["trade_date"],
            "exit_date": row_out["trade_date"],
            "exit_reason": "CASH",
            "strategy": "NO_TRADE",
            "lots": 0,
            "margin_inr": 0.0,
            "entry_mtm": 0.0,
            "exit_mtm": 0.0,
            "fees_inr": 0.0,
            "pnl_inr": 0.0,
            "rom": 0.0,
            "legs": [],
        }

    unit_legs = build_strategy_legs(
        strategy,
        spot_in,
        t_in,
        r_in,
        iv_in,
        strike_step=spec.strike_step,
        lots=1,
    )
    unit_margin = margin_requirement(strategy, unit_legs, spot_in, lot_size=spec.lot_size)
    if unit_margin <= 0:
        return None

    budget = _scaled_budget(capital, risk_budget_pct, iv_in, vol_target_annual)
    lots = min(max_lots, int(budget // unit_margin))
    if lots <= 0:
        return None
    legs = [
        OptionLeg(
            option_type=leg.option_type,
            strike=leg.strike,
            qty=leg.qty * lots,
            target_delta=leg.target_delta,
            entry_price=leg.entry_price,
            delta=leg.delta,
            gamma=leg.gamma,
            theta=leg.theta,
            vega=leg.vega,
        )
        for leg in unit_legs
    ]
    margin = unit_margin * lots
    entry_mtm = sum(leg.qty * leg.entry_price * spec.lot_size for leg in legs)
    entry_fee = costs.legs_fee(legs, lot_size=spec.lot_size, is_exit=False)

    exit_idx = max_exit_idx
    exit_reason = "HOLD_EXPIRY"
    exit_mtm = entry_mtm
    t_rem = t_in
    spot_out = spot_in
    iv_out = iv_in
    r_out = r_in

    for d in range(entry_idx + 1, max_exit_idx + 1):
        row_d = panel.iloc[d]
        spot_d = float(row_d["spot"])
        iv_d = float(row_d["iv_proxy"])
        r_d = float(row_d.get("risk_free_rate", 0.065) or 0.065)
        if not (np.isfinite(spot_d) and np.isfinite(iv_d) and spot_d > 0 and iv_d > 0):
            return None
        days_held = max(
            (pd.Timestamp(row_d["trade_date"]) - pd.Timestamp(row_in["trade_date"])).days, 1
        )
        t_d = max((dte_days - days_held) / 365.0, 0.0)
        mtm_d = value_legs(legs, spot_d, t_d, r_d, iv_d, lot_size=spec.lot_size)
        reason = _check_early_exit(
            entry_mtm=entry_mtm,
            pos_mtm=mtm_d,
            take_profit_credit_pct=take_profit_credit_pct,
            stop_loss_credit_mult=stop_loss_credit_mult,
        )
        exit_idx = d
        exit_mtm = mtm_d
        t_rem = t_d
        spot_out = spot_d
        iv_out = iv_d
        r_out = r_d
        if reason is not None:
            exit_reason = reason
            break

    exit_legs = [
        OptionLeg(
            option_type=leg.option_type,
            strike=leg.strike,
            qty=leg.qty,
            target_delta=leg.target_delta,
            entry_price=bsm_price(spot_out, leg.strike, t_rem, r_out, iv_out, leg.option_type),
        )
        for leg in legs
    ]
    exit_fee = costs.legs_fee(exit_legs, lot_size=spec.lot_size, is_exit=True)
    fees = entry_fee + exit_fee
    pnl = (exit_mtm - entry_mtm) - fees
    rom = pnl / margin if margin > 0 else 0.0

    return {
        "signal_date": panel.iloc[signal_idx]["trade_date"],
        "entry_date": row_in["trade_date"],
        "exit_date": panel.iloc[exit_idx]["trade_date"],
        "exit_reason": exit_reason,
        "strategy": strategy,
        "lots": lots,
        "margin_inr": float(margin),
        "entry_mtm": float(entry_mtm),
        "exit_mtm": float(exit_mtm),
        "fees_inr": float(fees),
        "pnl_inr": float(pnl),
        "rom": float(rom),
        "legs": legs,
    }


def build_strategy_payoff_table(
    panel: pd.DataFrame,
    *,
    symbol: str,
    hold_days: int = 5,
    dte_days: int = 21,
    costs: IndiaOptionsCosts | None = None,
    reference_capital: float = 2_000_000.0,
    risk_budget_pct: float = 0.15,
    strategies: tuple[str, ...] = CANDIDATE_STRATEGIES,
    take_profit_credit_pct: float | None = 0.50,
    stop_loss_credit_mult: float | None = 2.0,
    vol_target_annual: float | None = 0.16,
) -> pd.DataFrame:
    """Compute net-of-cost return-on-margin (``rom_<STRATEGY>``) for every signal date."""
    costs = costs or IndiaOptionsCosts()
    rows: list[dict[str, Any]] = []
    for sig_idx in range(len(panel) - hold_days - 1):
        rec: dict[str, Any] = {
            "signal_idx": sig_idx,
            "trade_date": panel.iloc[sig_idx]["trade_date"],
            "entry_date": panel.iloc[sig_idx + 1]["trade_date"],
            "exit_date": panel.iloc[sig_idx + 1 + hold_days]["trade_date"],
        }
        for strat in strategies:
            sim = simulate_single_trade(
                panel,
                sig_idx,
                strat,
                symbol=symbol,
                hold_days=hold_days,
                dte_days=dte_days,
                costs=costs,
                capital=reference_capital,
                risk_budget_pct=risk_budget_pct,
                take_profit_credit_pct=take_profit_credit_pct,
                stop_loss_credit_mult=stop_loss_credit_mult,
                vol_target_annual=vol_target_annual,
            )
            rec[f"rom_{strat}"] = sim["rom"] if sim is not None else np.nan
        rows.append(rec)
    columns = ["signal_idx", "trade_date", "entry_date", "exit_date"] + [
        f"rom_{strategy}" for strategy in strategies
    ]
    return pd.DataFrame(rows, columns=columns)


def run_options_backtest(
    panel: pd.DataFrame,
    config: OptionsBacktestConfig,
    *,
    signals: pd.Series | None = None,
    costs: IndiaOptionsCosts | None = None,
) -> OptionsBacktestResult:
    """Run a non-overlapping rolling options backtest with daily MTM, TP/SL, and Greek tracking."""
    config.validate()
    costs = costs or IndiaOptionsCosts()
    spec = UNDERLYING_SPECS[config.symbol.upper()]

    work = panel.sort_values("trade_date").reset_index(drop=True).copy()
    work["trade_date_dt"] = pd.to_datetime(work["trade_date"]).dt.date
    work = work[(work["trade_date_dt"] >= config.start) & (work["trade_date_dt"] <= config.end)]
    work = work.dropna(subset=["spot", "iv_proxy"]).reset_index(drop=True)
    if len(work) < config.hold_days + 5:
        raise ValueError("Insufficient market history inside requested backtest window")

    if signals is not None:
        sig_series = signals.reindex(work["trade_date_dt"]).fillna("NO_TRADE")
    else:
        sig_series = pd.Series(config.strategy, index=work["trade_date_dt"])

    cash = float(config.initial_capital)
    collateral_cum_interest = 0.0
    daily_rows: list[dict[str, Any]] = [
        {
            "trade_date": pd.Timestamp(work.iloc[0]["trade_date_dt"]),
            "strategy": config.initial_capital,
            "strategy_collateral": config.initial_capital,
            "spot_benchmark": config.initial_capital,
            "net_delta": 0.0,
            "net_gamma": 0.0,
            "net_theta": 0.0,
            "net_vega": 0.0,
        }
    ]
    trade_rows: list[dict[str, Any]] = []

    spot_start = float(work.iloc[0]["spot"])
    idx = 0
    while idx < len(work) - config.hold_days - 1:
        sig_date = work.iloc[idx]["trade_date_dt"]
        strat = str(sig_series.iloc[idx])
        if strat not in STRATEGIES:
            strat = "NO_TRADE"

        entry_idx = idx + 1
        max_exit_idx = min(entry_idx + min(config.hold_days, config.dte_days), len(work) - 1)
        row_in = work.iloc[entry_idx]
        spot_in = float(row_in["spot"])
        iv_in = float(row_in["iv_proxy"])
        r_in = float(
            row_in.get("risk_free_rate", config.risk_free_rate_fallback)
            or config.risk_free_rate_fallback
        )

        t_in = config.dte_days / 365.0
        unit_legs = build_strategy_legs(
            strat,
            spot_in,
            t_in,
            r_in,
            iv_in,
            strike_step=spec.strike_step,
            lots=1,
        )
        unit_margin = margin_requirement(strat, unit_legs, spot_in, lot_size=spec.lot_size)
        if strat == "NO_TRADE" or unit_margin <= 0 or cash < unit_margin:
            legs: list[OptionLeg] = []
            lots = 0
            margin = 0.0
            entry_mtm = 0.0
            entry_fee = 0.0
        else:
            budget = _scaled_budget(cash, config.risk_budget_pct, iv_in, config.vol_target_annual)
            lots = min(config.max_lots, int(budget // unit_margin))
            if lots <= 0:
                legs = []
                margin = 0.0
                entry_mtm = 0.0
                entry_fee = 0.0
            else:
                legs = [
                    OptionLeg(
                        option_type=leg.option_type,
                        strike=leg.strike,
                        qty=leg.qty * lots,
                        target_delta=leg.target_delta,
                        entry_price=leg.entry_price,
                        delta=leg.delta,
                        gamma=leg.gamma,
                        theta=leg.theta,
                        vega=leg.vega,
                    )
                    for leg in unit_legs
                ]
                margin = unit_margin * lots
                entry_mtm = sum(leg.qty * leg.entry_price * spec.lot_size for leg in legs)
                entry_fee = costs.legs_fee(legs, lot_size=spec.lot_size, is_exit=False)
                cash -= entry_mtm + entry_fee

        if not legs:
            row_cash = work.iloc[entry_idx]
            daily_rows.append(
                {
                    "trade_date": pd.Timestamp(row_cash["trade_date_dt"]),
                    "strategy": cash,
                    "strategy_collateral": cash,
                    "spot_benchmark": config.initial_capital
                    * (float(row_cash["spot"]) / spot_start),
                    "net_delta": 0.0,
                    "net_gamma": 0.0,
                    "net_theta": 0.0,
                    "net_vega": 0.0,
                }
            )
            idx += 1
            continue

        actual_exit_idx = max_exit_idx
        for d in range(entry_idx, max_exit_idx + 1):
            row_d = work.iloc[d]
            spot_d = float(row_d["spot"])
            iv_d = float(row_d["iv_proxy"])
            r_d = float(
                row_d.get("risk_free_rate", config.risk_free_rate_fallback)
                or config.risk_free_rate_fallback
            )
            days_elapsed = max(
                (pd.Timestamp(row_d["trade_date_dt"]) - pd.Timestamp(row_in["trade_date_dt"])).days,
                0,
            )
            t_rem = max((config.dte_days - days_elapsed) / 365.0, 0.0)

            if legs:
                greeks = portfolio_greeks(legs, spot_d, t_rem, r_d, iv_d, lot_size=spec.lot_size)
                pos_mtm = greeks["price"]
                early_reason = (
                    _check_early_exit(
                        entry_mtm=entry_mtm,
                        pos_mtm=pos_mtm,
                        take_profit_credit_pct=config.take_profit_credit_pct,
                        stop_loss_credit_mult=config.stop_loss_credit_mult,
                    )
                    if d > entry_idx
                    else None
                )
            else:
                greeks = {"delta": 0.0, "gamma": 0.0, "theta": 0.0, "vega": 0.0}
                pos_mtm = 0.0
                early_reason = None

            should_exit = bool(legs) and (d == max_exit_idx or early_reason is not None)
            exit_reason = early_reason or "HOLD_EXPIRY"

            if should_exit:
                exit_legs = [
                    OptionLeg(
                        option_type=leg.option_type,
                        strike=leg.strike,
                        qty=leg.qty,
                        target_delta=leg.target_delta,
                        entry_price=bsm_price(
                            spot_d, leg.strike, t_rem, r_d, iv_d, leg.option_type
                        ),
                    )
                    for leg in legs
                ]
                exit_fee = costs.legs_fee(exit_legs, lot_size=spec.lot_size, is_exit=True)
                cash += pos_mtm - exit_fee
                pnl = (pos_mtm - entry_mtm) - (entry_fee + exit_fee)
                trade_rows.append(
                    {
                        "signal_date": sig_date,
                        "entry_date": row_in["trade_date_dt"],
                        "exit_date": row_d["trade_date_dt"],
                        "exit_reason": exit_reason,
                        "strategy": strat,
                        "spot_entry": spot_in,
                        "spot_exit": spot_d,
                        "iv_entry": iv_in,
                        "iv_exit": iv_d,
                        "lots": lots,
                        "margin_inr": margin,
                        "fees_inr": entry_fee + exit_fee,
                        "pnl_inr": pnl,
                        "rom": pnl / margin if margin > 0 else 0.0,
                        "strikes": ",".join(f"{leg.strike:.0f}{leg.option_type}" for leg in legs),
                    }
                )
                equity_d = cash
                actual_exit_idx = d
                greeks = {"delta": 0.0, "gamma": 0.0, "theta": 0.0, "vega": 0.0}
            else:
                equity_d = cash + pos_mtm

            if daily_rows:
                pledged_base = max(equity_d - margin * 0.15, 0.0)
                col_rate = (
                    config.collateral_yield_annual
                    if config.collateral_yield_annual > 0
                    else DEFAULT_COLLATERAL_YIELD
                )
                collateral_cum_interest += pledged_base * (col_rate / TRADING_DAYS)

            pure_equity_d = equity_d + (
                collateral_cum_interest if config.collateral_yield_annual > 0 else 0.0
            )
            collateral_equity_d = equity_d + collateral_cum_interest

            daily_rows.append(
                {
                    "trade_date": pd.Timestamp(row_d["trade_date_dt"]),
                    "strategy": pure_equity_d,
                    "strategy_collateral": collateral_equity_d,
                    "spot_benchmark": config.initial_capital * (spot_d / spot_start),
                    "net_delta": greeks["delta"],
                    "net_gamma": greeks["gamma"],
                    "net_theta": greeks["theta"],
                    "net_vega": greeks["vega"],
                }
            )
            if should_exit:
                break

        idx = actual_exit_idx

    equity_df = (
        pd.DataFrame(daily_rows)
        .drop_duplicates(subset=["trade_date"], keep="last")
        .set_index("trade_date")
        .sort_index()
    )
    trades_df = pd.DataFrame(trade_rows)

    strat_stats = performance_stats(equity_df["strategy"])
    col_stats = performance_stats(equity_df["strategy_collateral"])
    bench_stats = performance_stats(equity_df["spot_benchmark"])

    n_trades = int(len(trades_df))
    if n_trades > 0:
        wins = trades_df[trades_df["pnl_inr"] > 0]
        losses = trades_df[trades_df["pnl_inr"] < 0]
        win_rate = float(len(wins) / n_trades)
        gross_profit = float(wins["pnl_inr"].sum())
        gross_loss = float(abs(losses["pnl_inr"].sum()))
        profit_factor = float(gross_profit / gross_loss) if gross_loss > 1e-9 else float("inf")
        total_fees = float(trades_df["fees_inr"].sum())
        avg_rom = float(trades_df["rom"].mean())
        tp_rate = float((trades_df["exit_reason"] == "TAKE_PROFIT").mean())
        sl_rate = float((trades_df["exit_reason"] == "STOP_LOSS").mean())
    else:
        win_rate = 0.0
        profit_factor = 0.0
        total_fees = 0.0
        avg_rom = 0.0
        tp_rate = 0.0
        sl_rate = 0.0

    stats = {
        **strat_stats,
        "collateral_cagr": col_stats["cagr"],
        "collateral_sharpe": col_stats["sharpe"],
        "collateral_max_drawdown": col_stats["max_drawdown"],
        "benchmark_total_return": bench_stats["total_return"],
        "benchmark_cagr": bench_stats["cagr"],
        "benchmark_volatility": bench_stats["volatility"],
        "benchmark_sharpe": bench_stats["sharpe"],
        "benchmark_max_drawdown": bench_stats["max_drawdown"],
        "excess_cagr": strat_stats["cagr"] - bench_stats["cagr"],
        "n_trades": float(n_trades),
        "win_rate": win_rate,
        "profit_factor": profit_factor if math.isfinite(profit_factor) else 99.0,
        "avg_trade_rom": avg_rom,
        "take_profit_rate": tp_rate,
        "stop_loss_rate": sl_rate,
        "total_fees_inr": total_fees,
        "fees_pct_of_capital": total_fees / config.initial_capital,
    }

    notes = [
        "Stage-1 parametric BSM backtest priced from spot, GSEC_10Y_YIELD, and India VIX (or RV-scaled VIX for BANKNIFTY).",
        "Signals use information at t close; trades enter at t+1 close, mark-to-market daily, and honor 50% credit TP / 2x credit SL exits.",
        "Pure strategy metrics isolate options alpha with 0% idle cash return; collateral_cagr reflects pledging free capital in 5.5% LiquidBees/T-Bills.",
    ]
    return OptionsBacktestResult(
        config=config, stats=stats, equity=equity_df, trades=trades_df, notes=notes
    )


def compare_strategies(
    panel: pd.DataFrame,
    *,
    symbol: str = "NIFTY",
    start: date = date(2018, 1, 1),
    end: date = date(2026, 12, 16),
    hold_days: int = 5,
    dte_days: int = 21,
    risk_budget_pct: float = 0.15,
    costs: IndiaOptionsCosts | None = None,
) -> dict[str, dict[str, float]]:
    """Run identical fixed-horizon backtests across every built-in option structure."""
    out: dict[str, dict[str, float]] = {}
    for strat in CANDIDATE_STRATEGIES:
        cfg = OptionsBacktestConfig(
            symbol=symbol,
            strategy=strat,
            start=start,
            end=end,
            hold_days=hold_days,
            dte_days=dte_days,
            risk_budget_pct=risk_budget_pct,
        )
        res = run_options_backtest(panel, cfg, costs=costs)
        out[strat] = res.stats
    return out
