"""Decision factors computed from Champion's own data.

Pure functions over plain rows/frames so they can be unit-tested without
ClickHouse. Rules that keep the numbers honest:

* Prices are split/bonus adjusted (see ``adjustments``) before any return,
  volatility or drawdown is computed.
* A filing is visible only from its ``filing_date`` (no look-ahead).
* Trailing earnings need four contiguous quarters; otherwise the figure is
  absent (never silently extrapolated).
* Ownership is limited to promoter holding: the source has no FII/DII/MF/pledge.
"""

from __future__ import annotations

import math
from collections.abc import Iterable
from datetime import date, timedelta
from typing import Any

import numpy as np
import polars as pl

TRADING_DAYS_YEAR = 252
MIN_LIQUIDITY_INR = 1e7  # 1 crore average daily traded value to be ranked
QUARTER_GAP_DAYS = (80, 100)
SHARE_RATIO_BOUNDS = (
    0.4,
    2.5,
)  # implied vs paid-up share count; allows minorities/preference capital
MIN_PLAUSIBLE_PE = 1.0
MIN_PLAUSIBLE_PB = 0.05

# Documented weights for the blended score.
BLEND_WEIGHTS = {"quality": 0.4, "value": 0.3, "momentum": 0.3}


def _pct(a: float | None, b: float | None) -> float | None:
    if a is None or b is None or b == 0 or not math.isfinite(a) or not math.isfinite(b):
        return None
    return a / b - 1.0


def price_factors(
    symbol: str,
    dates: list[date],
    close: list[float],
    value: list[float | None],
    *,
    high: list[float | None] | None = None,
    low: list[float | None] | None = None,
    num_trades: list[float | None] | None = None,
) -> dict[str, Any]:
    """Momentum/risk/liquidity/microstructure factors from one symbol's history (oldest first)."""
    n = len(close)
    if n == 0:
        return {"symbol": symbol}
    c = np.asarray(close, dtype=float)
    out: dict[str, Any] = {"symbol": symbol, "price_date": dates[-1], "close_adj": float(c[-1])}
    for label, back in (("ret_1m", 21), ("ret_3m", 63), ("ret_6m", 126), ("ret_12m", 252)):
        out[label] = _pct(c[-1], c[-1 - back]) if n > back else None
    # classic 12-1 momentum: skip the most recent month
    out["mom_12_1"] = _pct(c[-22], c[-253]) if n > 252 else None
    window = c[-TRADING_DAYS_YEAR:]
    out["dist_52w_high"] = _pct(c[-1], float(window.max())) if len(window) >= 60 else None
    if len(window) >= 60:
        rets = np.diff(np.log(window))
        vol_1y = float(rets.std(ddof=1) * math.sqrt(TRADING_DAYS_YEAR))
        out["volatility_1y"] = vol_1y
        # Largest single-day move after adjustment: a very large value usually means an
        # unadjusted demerger/merger or bad print, so callers should treat returns with care.
        out["max_1d_move"] = float(np.abs(np.expm1(rets)).max())
        running_max = np.maximum.accumulate(window)
        out["max_drawdown_1y"] = float((window / running_max - 1.0).min())

        # Risk-adjusted momentum, path smoothness, downside vol, vol compression, and MAX lottery factor
        rets_6m = rets[-126:] if len(rets) >= 126 else rets
        vol_6m = (
            float(rets_6m.std(ddof=1) * math.sqrt(TRADING_DAYS_YEAR))
            if len(rets_6m) >= 30
            else None
        )
        out["mom_sharpe_6m"] = (
            out["ret_6m"] / vol_6m
            if out["ret_6m"] is not None and vol_6m is not None and vol_6m > 1e-4
            else None
        )
        out["mom_sharpe_12_1"] = (
            out["mom_12_1"] / vol_1y if out["mom_12_1"] is not None and vol_1y > 1e-4 else None
        )
        out["ret_pos_pct_6m"] = float((rets_6m > 0).mean()) if len(rets_6m) >= 60 else None
        neg_rets = rets[rets < 0]
        out["downside_vol_1y"] = (
            float(math.sqrt(float(np.mean(neg_rets**2)) * TRADING_DAYS_YEAR))
            if len(neg_rets) >= 10
            else None
        )
        vol_20 = (
            float(rets[-20:].std(ddof=1) * math.sqrt(TRADING_DAYS_YEAR))
            if len(rets) >= 20
            else None
        )
        out["vol_ratio_20_252"] = vol_20 / vol_1y if vol_20 is not None and vol_1y > 1e-6 else None
        out["max_ret_20d"] = float(np.expm1(rets[-20:]).max()) if len(rets) >= 20 else None
    else:
        out["volatility_1y"] = out["max_drawdown_1y"] = out["max_1d_move"] = None
        out["mom_sharpe_6m"] = out["mom_sharpe_12_1"] = out["ret_pos_pct_6m"] = None
        out["downside_vol_1y"] = out["vol_ratio_20_252"] = out["max_ret_20d"] = None
    out["sma_50"] = float(c[-50:].mean()) if n >= 50 else None
    out["sma_200"] = float(c[-200:].mean()) if n >= 200 else None
    out["above_sma_200"] = None if out["sma_200"] is None else bool(c[-1] > out["sma_200"])
    out["dist_sma_200"] = _pct(c[-1], out["sma_200"]) if out["sma_200"] is not None else None
    traded = [v for v in value[-20:] if v is not None]
    out["avg_value_20d"] = float(np.mean(traded)) if len(traded) >= 10 else None

    if n >= 21 and len(traded) >= 10:
        rets_20 = np.diff(np.log(c[-21:]))
        vals_20 = np.array([v if v is not None else np.nan for v in value[-20:]], dtype=float)
        valid_illiq = np.isfinite(vals_20)
        if valid_illiq.sum() >= 10:
            illiq_terms = np.abs(np.expm1(rets_20[valid_illiq])) / np.maximum(
                vals_20[valid_illiq] / 1e7, 0.01
            )
            out["amihud_illiq_20d"] = float(np.mean(illiq_terms))
        else:
            out["amihud_illiq_20d"] = None
    else:
        out["amihud_illiq_20d"] = None

    if high is not None and low is not None and len(high) == n and len(low) == n and n >= 20:
        h20 = np.array([x if x is not None else np.nan for x in high[-20:]], dtype=float)
        l20 = np.array([x if x is not None else np.nan for x in low[-20:]], dtype=float)
        c20 = c[-20:]
        valid_hl = np.isfinite(h20) & np.isfinite(l20) & (c20 > 0)
        if valid_hl.sum() >= 10:
            hl = h20[valid_hl] - l20[valid_hl]
            # Normalize range/CLV relative to raw/consistent intraday bars when close falls in [low, high],
            # noting high/low share the same pre/post-split scale on any single trading day; wait—if raw high/low
            # are passed with adjusted close on pre-split dates, guard with ratio only when high >= low > 0.
            clv = np.divide(
                c20[valid_hl] - l20[valid_hl],
                hl,
                out=np.full_like(hl, 0.5, dtype=float),
                where=hl > 1e-6,
            )
            out["intraday_clv_20d"] = float(np.mean(np.clip(clv, 0.0, 1.0)))
            out["hl_range_20d"] = float(np.mean(np.maximum(hl, 0.0) / c20[valid_hl]))
        else:
            out["intraday_clv_20d"] = out["hl_range_20d"] = None
    else:
        out["intraday_clv_20d"] = out["hl_range_20d"] = None

    if num_trades is not None and len(num_trades) == n and n >= 20:
        v20 = np.array([x if x is not None else np.nan for x in value[-20:]], dtype=float)
        t20 = np.array([x if x is not None else np.nan for x in num_trades[-20:]], dtype=float)
        valid_tx = np.isfinite(v20) & np.isfinite(t20) & (t20 > 0)
        out["avg_trade_size_20d"] = (
            float(np.mean(v20[valid_tx] / t20[valid_tx])) if valid_tx.sum() >= 10 else None
        )
    else:
        out["avg_trade_size_20d"] = None
    return out


def _contiguous_quarters(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Newest-first prefix of rows whose period ends are ~one quarter apart."""
    chain: list[dict[str, Any]] = []
    for row in rows:
        if chain and not (
            QUARTER_GAP_DAYS[0]
            <= (chain[-1]["period_end_date"] - row["period_end_date"]).days
            <= QUARTER_GAP_DAYS[1]
        ):
            break
        chain.append(row)
    return chain


def _latest_non_null(rows: list[dict[str, Any]], key: str, max_age_days: int, ref: date) -> Any:
    for row in rows:
        if (ref - row["period_end_date"]).days > max_age_days:
            return None
        if row.get(key) is not None:
            return row[key]
    return None


def fundamental_factors(
    symbol: str, filings: Iterable[dict[str, Any]], close: float | None, as_of: date
) -> dict[str, Any]:
    """Growth, margin, return and valuation factors for one symbol as known on ``as_of``."""
    rows = [
        r
        for r in filings
        if r["period_type"] == "QUARTERLY"
        and r.get("filing_date") is not None
        and r["filing_date"] <= as_of
    ]
    out: dict[str, Any] = {"symbol": symbol}
    if not rows:
        return out
    # Prefer consolidated; use standalone only when it gives a usable four-quarter
    # run and consolidated does not (never mix the two within one series).
    by_type: dict[str, list[dict[str, Any]]] = {}
    for r in rows:
        by_type.setdefault(r["statement_type"], []).append(r)
    for series in by_type.values():
        series.sort(key=lambda r: r["period_end_date"], reverse=True)
    consolidated = by_type.get("CONSOLIDATED", [])
    standalone = by_type.get("STANDALONE", [])
    chosen = consolidated or standalone or rows
    if len(_contiguous_quarters(consolidated)) < 4 <= len(_contiguous_quarters(standalone)):
        chosen = standalone
    out["statement_basis"] = chosen[0]["statement_type"]
    latest = chosen[0]
    ref = latest["period_end_date"]
    out["latest_period"] = ref
    out["latest_filing_date"] = latest["filing_date"]

    chain = _contiguous_quarters(chosen)
    ttm = chain[:4] if len(chain) >= 4 else []
    if ttm:
        eps = [r.get("basic_earnings_loss_per_share_from_continuing_operations") for r in ttm]
        rev = [r.get("revenue_from_operations") for r in ttm]
        pat = [r.get("profit_loss_for_period") for r in ttm]
        out["ttm_eps"] = sum(eps) if all(v is not None for v in eps) else None
        out["ttm_revenue"] = sum(rev) if all(v is not None for v in rev) else None
        out["ttm_profit"] = sum(pat) if all(v is not None for v in pat) else None

    year_ago = next((r for r in chosen if abs((ref - r["period_end_date"]).days - 365) <= 15), None)
    if year_ago is not None:
        out["revenue_yoy"] = _pct(
            latest.get("revenue_from_operations"),
            _positive(year_ago.get("revenue_from_operations")),
        )
        out["profit_yoy"] = _pct(
            latest.get("profit_loss_for_period"), _positive(year_ago.get("profit_loss_for_period"))
        )
        out["eps_yoy"] = _pct(
            latest.get("basic_earnings_loss_per_share_from_continuing_operations"),
            _positive(year_ago.get("basic_earnings_loss_per_share_from_continuing_operations")),
        )
        nm, nm_prev = latest.get("net_margin"), year_ago.get("net_margin")
        out["net_margin_chg_yoy"] = None if nm is None or nm_prev is None else nm - nm_prev
        if out.get("profit_yoy") is not None and out.get("revenue_yoy") is not None:
            out["operating_leverage"] = out["profit_yoy"] - out["revenue_yoy"]
    out["net_margin"] = latest.get("net_margin")
    out["operating_margin"] = latest.get("operating_margin")

    equity = _latest_non_null(chosen, "equity", 460, ref)
    out["debt_to_equity"] = _latest_non_null(chosen, "debt_to_equity_ratio", 460, ref)
    if equity and equity > 0 and out.get("ttm_profit") is not None:
        out["roe_ttm"] = out["ttm_profit"] / equity * 100.0
    paid_up = _latest_non_null(chosen, "paid_up_value_of_equity_share_capital", 460, ref)
    face = _latest_non_null(chosen, "face_value_of_equity_share_capital", 460, ref)
    market_cap = close * paid_up / face if close and paid_up and face and face > 0 else None
    ttm_eps = out.get("ttm_eps")

    # Identity check: shares implied by profit/EPS must roughly equal paid-up/face-value shares.
    # When they disagree the inputs are in different units or from different entities, and any
    # multiple built on them is meaningless, so it is withheld rather than ranked.
    consistent: bool | None = None
    if paid_up and face and face > 0 and ttm_eps and out.get("ttm_profit") is not None:
        ratio = (out["ttm_profit"] / ttm_eps) / (paid_up / face)
        out["share_count_ratio"] = ratio
        consistent = SHARE_RATIO_BOUNDS[0] <= ratio <= SHARE_RATIO_BOUNDS[1]
    out["valuation_consistent"] = consistent
    if consistent is not False:
        pe = close / ttm_eps if close and ttm_eps and ttm_eps > 0 else None
        pb = market_cap / equity if market_cap and equity and equity > 0 else None
        # Final plausibility bounds for cases the identity cannot verify.
        if pe is not None and pe >= MIN_PLAUSIBLE_PE:
            out["pe_ttm"] = pe
        # Earnings yield keeps its sign: a loss-maker has a negative yield and must rank
        # last on value, not drop out of the measure (which let it rank on P/B alone).
        if close and ttm_eps is not None and ttm_eps / close <= 1.0 / MIN_PLAUSIBLE_PE:
            out["earnings_yield"] = ttm_eps / close
        if pb is not None and pb >= MIN_PLAUSIBLE_PB:
            out["pb"] = pb
        if market_cap is not None:
            out["market_cap_cr"] = market_cap
    out["quarters_contiguous"] = len(chain)
    return out


def _positive(value: float | None) -> float | None:
    """Growth against a zero or negative base is meaningless, so treat it as unknown."""
    return value if value is not None and value > 0 else None


def ownership_factors(symbol: str, rows: Iterable[dict[str, Any]], as_of: date) -> dict[str, Any]:
    """Promoter holding level and quarter-over-quarter change (the only holder split available)."""
    seen = sorted(
        (
            r
            for r in rows
            if r.get("promoter_shareholding_percent") is not None
            and (r.get("filing_date") is None or r["filing_date"] <= as_of)
        ),
        key=lambda r: r["quarter_end_date"],
        reverse=True,
    )
    out: dict[str, Any] = {"symbol": symbol}
    if not seen:
        return out
    latest = seen[0]
    out["promoter_pct"] = latest["promoter_shareholding_percent"]
    out["holding_quarter"] = latest["quarter_end_date"]
    prior = next(
        (r for r in seen[1:] if (latest["quarter_end_date"] - r["quarter_end_date"]).days >= 60),
        None,
    )
    if prior is not None:
        out["promoter_chg_qoq"] = (
            latest["promoter_shareholding_percent"] - prior["promoter_shareholding_percent"]
        )
    return out


def deal_flow(
    deals: Iterable[dict[str, Any]], as_of: date, days: int = 90
) -> dict[str, dict[str, Any]]:
    """Net bulk/block deal value (INR) per symbol over the trailing window."""
    start = as_of - timedelta(days=days)
    agg: dict[str, dict[str, Any]] = {}
    for d in deals:
        if not (start < d["deal_date"] <= as_of) or not d.get("quantity") or not d.get("avg_price"):
            continue
        sign = 1.0 if str(d["transaction_type"]).upper() == "BUY" else -1.0
        slot = agg.setdefault(
            d["symbol"], {"symbol": d["symbol"], "net_deal_value_90d": 0.0, "deals_90d": 0}
        )
        slot["net_deal_value_90d"] += sign * float(d["quantity"]) * float(d["avg_price"])
        slot["deals_90d"] += 1
    return agg


def add_scores(frame: pl.DataFrame) -> pl.DataFrame:
    """Percentile-rank scores (0-100) across the liquid, fresh universe.

    Rows outside the universe keep null scores so they cannot distort ranks.
    """
    needed = [
        "net_margin",
        "roe_ttm",
        "revenue_yoy",
        "profit_yoy",
        "earnings_yield",
        "pb",
        "mom_12_1",
        "ret_6m",
        "dist_52w_high",
        "promoter_chg_qoq",
    ]
    frame = frame.with_columns(
        [pl.lit(None, dtype=pl.Float64).alias(c) for c in needed if c not in frame.columns]
    )
    ranked = frame.filter(pl.col("in_universe"))

    def pct_rank(col: str, *, higher_is_better: bool = True) -> pl.Expr:
        r = pl.col(col).rank("average", descending=not higher_is_better)
        n = pl.col(col).count()
        return (
            pl.when(pl.col(col).is_null())
            .then(None)
            .otherwise((r - 1) / pl.when(n > 1).then(n - 1).otherwise(1) * 100.0)
        )

    ranked = ranked.with_columns(
        [
            pct_rank("net_margin").alias("_r_nm"),
            pct_rank("roe_ttm").alias("_r_roe"),
            pct_rank("revenue_yoy").alias("_r_rev"),
            pct_rank("profit_yoy").alias("_r_pat"),
            pct_rank("earnings_yield").alias("_r_ey"),
            pct_rank("pb", higher_is_better=False).alias("_r_pb"),
            pct_rank("mom_12_1").alias("_r_m12"),
            pct_rank("ret_6m").alias("_r_m6"),
            pct_rank("dist_52w_high").alias("_r_hi"),
            pct_rank("promoter_chg_qoq").alias("_r_own"),
        ]
    )

    def mean_of(cols: list[str], minimum: int) -> pl.Expr:
        present = pl.sum_horizontal([pl.col(c).is_not_null().cast(pl.Int32) for c in cols])
        return (
            pl.when(present >= minimum)
            .then(pl.mean_horizontal(*[pl.col(c) for c in cols]))
            .otherwise(None)
        )

    ranked = ranked.with_columns(
        [
            mean_of(["_r_nm", "_r_roe", "_r_rev", "_r_pat"], 2).alias("quality_score"),
            mean_of(["_r_ey", "_r_pb"], 2).alias("value_score"),
            mean_of(["_r_m12", "_r_m6", "_r_hi"], 2).alias("momentum_score"),
            pl.col("_r_own").alias("ownership_score"),
        ]
    )
    q, v, m = BLEND_WEIGHTS["quality"], BLEND_WEIGHTS["value"], BLEND_WEIGHTS["momentum"]
    ranked = ranked.with_columns(
        pl.when(
            pl.col("quality_score").is_not_null()
            & pl.col("value_score").is_not_null()
            & pl.col("momentum_score").is_not_null()
        )
        .then(
            pl.col("quality_score") * q + pl.col("value_score") * v + pl.col("momentum_score") * m
        )
        .otherwise(None)
        .alias("blend_score")
    ).select(
        [
            "symbol",
            "quality_score",
            "value_score",
            "momentum_score",
            "ownership_score",
            "blend_score",
        ]
    )
    return frame.join(ranked, on="symbol", how="left", coalesce=True)


def assemble_snapshot(
    as_of: date,
    prices: list[dict[str, Any]],
    fundamentals: list[dict[str, Any]],
    ownership: list[dict[str, Any]],
    deals: dict[str, dict[str, Any]],
) -> pl.DataFrame:
    """Join all factor groups into one row per symbol with universe flags and scores."""
    base = pl.DataFrame(prices, infer_schema_length=None)
    if base.is_empty():
        return base
    for extra in (fundamentals, ownership, list(deals.values())):
        if extra:
            base = base.join(pl.DataFrame(extra, infer_schema_length=None), on="symbol", how="left")
    for col in ("net_deal_value_90d", "deals_90d"):
        if col not in base.columns:
            base = base.with_columns(pl.lit(None, dtype=pl.Float64).alias(col))
    base = base.with_columns(
        (
            (pl.col("price_date") == as_of)
            & (pl.col("avg_value_20d").fill_null(0) >= MIN_LIQUIDITY_INR)
            & pl.col("is_equity").fill_null(True)
        ).alias("in_universe"),
        pl.lit(as_of).alias("as_of"),
    )
    return add_scores(base)
