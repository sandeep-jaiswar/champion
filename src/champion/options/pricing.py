"""Black-Scholes-Merton pricing, Greeks, and declarative multi-leg option structures."""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Literal

import numpy as np
from scipy.stats import norm

OptionType = Literal["CE", "PE"]

# (option_type, target_signed_delta, quantity_sign)
LegTemplate = tuple[OptionType, float, int]


@dataclass(frozen=True)
class StrategySpec:
    """Metadata and leg templates for a named options payoff structure."""

    name: str
    direction: str  # BULLISH | BEARISH | NEUTRAL | VOLATILITY | CASH
    vol_bias: str  # SHORT_VOL | LONG_VOL | LOW_VEGA | NONE
    legs: tuple[LegTemplate, ...]
    description: str


STRATEGY_SPECS: dict[str, StrategySpec] = {
    "BULL_CALL_SPREAD": StrategySpec(
        name="BULL_CALL_SPREAD",
        direction="BULLISH",
        vol_bias="LOW_VEGA",
        legs=(("CE", 0.50, 1), ("CE", 0.25, -1)),
        description="Long ATM call + short 25-delta OTM call (defined-risk bullish debit spread).",
    ),
    "BULL_PUT_SPREAD": StrategySpec(
        name="BULL_PUT_SPREAD",
        direction="BULLISH",
        vol_bias="SHORT_VOL",
        legs=(("PE", -0.30, -1), ("PE", -0.15, 1)),
        description="Short 30-delta put + long 15-delta put (bullish/neutral theta & VRP capture).",
    ),
    "BEAR_PUT_SPREAD": StrategySpec(
        name="BEAR_PUT_SPREAD",
        direction="BEARISH",
        vol_bias="LOW_VEGA",
        legs=(("PE", -0.50, 1), ("PE", -0.25, -1)),
        description="Long ATM put + short 25-delta OTM put (defined-risk bearish debit spread).",
    ),
    "BEAR_CALL_SPREAD": StrategySpec(
        name="BEAR_CALL_SPREAD",
        direction="BEARISH",
        vol_bias="SHORT_VOL",
        legs=(("CE", 0.30, -1), ("CE", 0.15, 1)),
        description="Short 30-delta call + long 15-delta call (bearish/neutral theta & VRP capture).",
    ),
    "IRON_CONDOR": StrategySpec(
        name="IRON_CONDOR",
        direction="NEUTRAL",
        vol_bias="SHORT_VOL",
        legs=(("PE", -0.20, -1), ("PE", -0.10, 1), ("CE", 0.20, -1), ("CE", 0.10, 1)),
        description="Short 20-delta strangle hedged with 10-delta wings (range-bound VRP capture).",
    ),
    "LONG_STRADDLE": StrategySpec(
        name="LONG_STRADDLE",
        direction="VOLATILITY",
        vol_bias="LONG_VOL",
        legs=(("CE", 0.50, 1), ("PE", -0.50, 1)),
        description="Long ATM call + long ATM put (long gamma/vega breakout structure).",
    ),
    "SHORT_STRANGLE": StrategySpec(
        name="SHORT_STRANGLE",
        direction="NEUTRAL",
        vol_bias="SHORT_VOL",
        legs=(("CE", 0.20, -1), ("PE", -0.20, -1)),
        description="Short 20-delta call + short 20-delta put (high-conviction VRP capture).",
    ),
    "NO_TRADE": StrategySpec(
        name="NO_TRADE",
        direction="CASH",
        vol_bias="NONE",
        legs=(),
        description="Hold risk-free cash when expected net edge is insufficient.",
    ),
}

STRATEGIES = tuple(STRATEGY_SPECS.keys())


@dataclass(frozen=True)
class OptionLeg:
    """Concrete option leg priced at a given strike and expiry."""

    option_type: OptionType
    strike: float
    qty: int  # signed (+1 long, -1 short, scaled by lots)
    target_delta: float
    entry_price: float = 0.0
    delta: float = 0.0
    gamma: float = 0.0
    theta: float = 0.0
    vega: float = 0.0


def _d1_d2(spot: float, strike: float, t: float, r: float, sigma: float) -> tuple[float, float]:
    vol_sqrt_t = sigma * math.sqrt(t)
    d1 = (math.log(spot / strike) + (r + 0.5 * sigma * sigma) * t) / vol_sqrt_t
    d2 = d1 - vol_sqrt_t
    return d1, d2


def bsm_price(
    spot: float,
    strike: float,
    t: float,
    r: float,
    sigma: float,
    option_type: OptionType,
) -> float:
    """European Black-Scholes-Merton option price (zero dividend yield)."""
    if spot <= 0 or strike <= 0:
        return 0.0
    if t <= 1e-8:
        intrinsic = max(spot - strike, 0.0) if option_type == "CE" else max(strike - spot, 0.0)
        return float(intrinsic)
    if sigma <= 1e-8:
        discounted_strike = strike * math.exp(-r * t)
        return float(
            max(spot - discounted_strike, 0.0)
            if option_type == "CE"
            else max(discounted_strike - spot, 0.0)
        )
    d1, d2 = _d1_d2(spot, strike, t, r, sigma)
    disc = math.exp(-r * t)
    if option_type == "CE":
        return float(max(spot * norm.cdf(d1) - strike * disc * norm.cdf(d2), 0.0))
    return float(max(strike * disc * norm.cdf(-d2) - spot * norm.cdf(-d1), 0.0))


def bsm_greeks(
    spot: float,
    strike: float,
    t: float,
    r: float,
    sigma: float,
    option_type: OptionType,
) -> dict[str, float]:
    """Return price and BSM Greeks (theta per calendar day, vega per 1% IV move)."""
    if spot <= 0 or strike <= 0:
        return {"price": 0.0, "delta": 0.0, "gamma": 0.0, "theta": 0.0, "vega": 0.0}
    if t <= 1e-8:
        intrinsic = max(spot - strike, 0.0) if option_type == "CE" else max(strike - spot, 0.0)
        delta = (
            (1.0 if spot > strike else 0.0)
            if option_type == "CE"
            else (-1.0 if strike > spot else 0.0)
        )
        return {"price": float(intrinsic), "delta": delta, "gamma": 0.0, "theta": 0.0, "vega": 0.0}
    if sigma <= 1e-8:
        discounted_strike = strike * math.exp(-r * t)
        if option_type == "CE":
            price = max(spot - discounted_strike, 0.0)
            delta = 1.0 if spot > discounted_strike else 0.0
        else:
            price = max(discounted_strike - spot, 0.0)
            delta = -1.0 if discounted_strike > spot else 0.0
        return {"price": float(price), "delta": delta, "gamma": 0.0, "theta": 0.0, "vega": 0.0}

    sqrt_t = math.sqrt(t)
    d1, d2 = _d1_d2(spot, strike, t, r, sigma)
    pdf_d1 = float(norm.pdf(d1))
    disc = math.exp(-r * t)
    gamma = pdf_d1 / (spot * sigma * sqrt_t)
    vega = spot * pdf_d1 * sqrt_t * 0.01  # per 1 vol point (0.01)

    if option_type == "CE":
        cdf_d1 = float(norm.cdf(d1))
        cdf_d2 = float(norm.cdf(d2))
        price = max(spot * cdf_d1 - strike * disc * cdf_d2, 0.0)
        delta = cdf_d1
        theta_annual = -(spot * pdf_d1 * sigma) / (2.0 * sqrt_t) - r * strike * disc * cdf_d2
    else:
        cdf_md1 = float(norm.cdf(-d1))
        cdf_md2 = float(norm.cdf(-d2))
        price = max(strike * disc * cdf_md2 - spot * cdf_md1, 0.0)
        delta = -cdf_md1
        theta_annual = -(spot * pdf_d1 * sigma) / (2.0 * sqrt_t) + r * strike * disc * cdf_md2

    return {
        "price": float(price),
        "delta": float(delta),
        "gamma": float(gamma),
        "theta": float(theta_annual / 365.0),
        "vega": float(vega),
    }


def round_strike(strike: float, step: float) -> float:
    """Snap a continuous strike to the exchange strike grid."""
    if step <= 0:
        return float(strike)
    return float(round(strike / step) * step)


def strike_for_delta(
    spot: float,
    t: float,
    r: float,
    sigma: float,
    target_delta: float,
    option_type: OptionType,
    *,
    strike_step: float = 50.0,
) -> float:
    """Solve analytically for the BSM strike matching ``target_delta``, snapped to grid."""
    if spot <= 0 or t <= 0 or sigma <= 0:
        raise ValueError("spot, time, and volatility must be positive for delta inversion")
    if option_type == "CE":
        p = float(np.clip(target_delta, 0.02, 0.98))
        d1 = float(norm.ppf(p))
    else:
        p = float(np.clip(target_delta + 1.0, 0.02, 0.98))
        d1 = float(norm.ppf(p))
    strike = spot * math.exp((r + 0.5 * sigma * sigma) * t - d1 * sigma * math.sqrt(t))
    return max(strike_step, round_strike(strike, strike_step))


def build_strategy_legs(
    strategy: str,
    spot: float,
    t: float,
    r: float,
    sigma: float,
    *,
    strike_step: float = 50.0,
    lots: int = 1,
) -> list[OptionLeg]:
    """Construct concrete option legs with entry prices and Greeks for ``strategy``."""
    if strategy not in STRATEGY_SPECS:
        raise ValueError(f"Unknown options strategy: {strategy}")
    spec = STRATEGY_SPECS[strategy]
    if not spec.legs or lots <= 0:
        return []
    if t <= 0 or sigma <= 0 or spot <= 0:
        return []

    legs: list[OptionLeg] = []
    for opt_type, target_delta, qty_sign in spec.legs:
        strike = strike_for_delta(
            spot, t, r, sigma, target_delta, opt_type, strike_step=strike_step
        )
        g = bsm_greeks(spot, strike, t, r, sigma, opt_type)
        legs.append(
            OptionLeg(
                option_type=opt_type,
                strike=strike,
                qty=qty_sign * lots,
                target_delta=target_delta,
                entry_price=g["price"],
                delta=g["delta"],
                gamma=g["gamma"],
                theta=g["theta"],
                vega=g["vega"],
            )
        )
    if len(legs) == 2 and legs[0].option_type == legs[1].option_type:
        strikes = [leg.strike for leg in legs]
        if abs(strikes[0] - strikes[1]) < strike_step:
            return []
        if strategy in {"BULL_CALL_SPREAD", "BEAR_CALL_SPREAD"} and not strikes[0] < strikes[1]:
            return []
        if strategy in {"BEAR_PUT_SPREAD", "BULL_PUT_SPREAD"} and not strikes[0] > strikes[1]:
            return []
    return legs


def value_legs(
    legs: list[OptionLeg],
    spot: float,
    t_remaining: float,
    r: float,
    sigma: float,
    *,
    lot_size: int = 1,
) -> float:
    """Current INR mark-to-market value of a multi-leg position (positive = asset)."""
    total = 0.0
    for leg in legs:
        px = bsm_price(spot, leg.strike, t_remaining, r, sigma, leg.option_type)
        total += leg.qty * lot_size * px
    return float(total)


def portfolio_greeks(
    legs: list[OptionLeg],
    spot: float,
    t_remaining: float,
    r: float,
    sigma: float,
    *,
    lot_size: int = 1,
) -> dict[str, float]:
    """Aggregate INR Greeks across all legs."""
    agg = {"price": 0.0, "delta": 0.0, "gamma": 0.0, "theta": 0.0, "vega": 0.0}
    for leg in legs:
        scale = leg.qty * lot_size
        g = bsm_greeks(spot, leg.strike, t_remaining, r, sigma, leg.option_type)
        for k in agg:
            agg[k] += scale * g[k]
    return agg


def margin_requirement(
    strategy: str,
    legs: list[OptionLeg],
    spot: float,
    *,
    lot_size: int,
) -> float:
    """Conservative capital/margin locked in INR for sizing & return-on-capital calc.

    Defined-risk spreads lock the max width (or debit paid); naked short strangles
    reserve 18% of underlying notional per lot; long straddles reserve debit paid.
    """
    if strategy == "NO_TRADE" or not legs:
        return 0.0
    lots = max(abs(leg.qty) for leg in legs)
    net_debit = sum(leg.qty * leg.entry_price * lot_size for leg in legs)

    if strategy in ("BULL_CALL_SPREAD", "BEAR_PUT_SPREAD", "LONG_STRADDLE"):
        # Debit strategies can lose 100% of premium; reserve at least 4% of notional
        # per lot as risk-capital equivalent so sizing is comparable to credit spreads.
        return float(max(net_debit, spot * lot_size * lots * 0.04))

    if strategy in ("BULL_PUT_SPREAD", "BEAR_CALL_SPREAD"):
        strikes = [leg.strike for leg in legs]
        width = abs(max(strikes) - min(strikes)) * lot_size * lots
        return float(max(width - max(-net_debit, 0.0), spot * lot_size * lots * 0.02))

    if strategy == "IRON_CONDOR":
        puts = [leg.strike for leg in legs if leg.option_type == "PE"]
        calls = [leg.strike for leg in legs if leg.option_type == "CE"]
        put_width = (max(puts) - min(puts)) * lot_size * lots if len(puts) == 2 else 0.0
        call_width = (max(calls) - min(calls)) * lot_size * lots if len(calls) == 2 else 0.0
        max_width = max(put_width, call_width)
        return float(max(max_width - max(-net_debit, 0.0), spot * lot_size * lots * 0.03))

    # SHORT_STRANGLE (uncapped risk -> SPAN + exposure margin proxy)
    return float(spot * lot_size * lots * 0.18)
