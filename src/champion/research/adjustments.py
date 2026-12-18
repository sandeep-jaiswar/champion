"""Split/bonus price adjustment for research factors.

``normalized_equity_ohlc`` stores raw exchange prices (its ``adjustment_factor``
column is always 1), so any return, volatility, drawdown or moving average that
spans a split or bonus is wrong. This module derives adjustment events from
``corporate_actions`` and applies them to a close series.

Safety rule: an event is applied only if the observed price move on the ex-date
agrees with the claimed factor. A wrong or mis-dated factor would corrupt
history silently, so disagreeing events are rejected and reported instead.
"""

from __future__ import annotations

import math
import re
from dataclasses import dataclass, field
from datetime import date
from typing import Any

import polars as pl

MIN_FACTOR = 1.05
MAX_FACTOR = 200.0
# Observed/expected price ratio may differ by this much (market move on the day).
TOLERANCE = 0.35

_SPLIT_TEXT = re.compile(
    r"from\s+rs\.?\s*([\d.]+)\s*/?-?\s*per\s+share\s+to\s+re?s?\.?\s*([\d.]+)", re.IGNORECASE
)


def candidate_factors(row: dict[str, Any]) -> list[float]:
    """All plausible price-division factors a corporate-action row implies."""
    found: list[float] = []

    def add(value: float | None) -> None:
        if value is not None and MIN_FACTOR <= value <= MAX_FACTOR:
            found.append(round(float(value), 6))

    add(row.get("adjustment_factor"))
    old, new = row.get("split_old_shares"), row.get("split_new_shares")
    if old and new and old > 0:
        add(new / old)
    existing, bonus = row.get("bonus_existing"), row.get("bonus_new_shares")
    if existing and bonus and existing > 0:
        add((existing + bonus) / existing)
    match = _SPLIT_TEXT.search(row.get("purpose") or "")
    if match:
        try:
            old_fv, new_fv = float(match.group(1)), float(match.group(2))
            if new_fv > 0:
                add(old_fv / new_fv)
        except ValueError:
            pass
    return sorted(set(found))


@dataclass
class AdjustmentReport:
    applied: list[tuple[str, date, float]] = field(default_factory=list)
    rejected: list[tuple[str, date, str]] = field(default_factory=list)


def build_events(actions: pl.DataFrame) -> pl.DataFrame:
    """One row per (symbol, ex_date) with candidate factors, SPLIT/BONUS only."""
    rows = []
    wanted = actions.filter(pl.col("action_type").is_in(["SPLIT", "BONUS"]))
    by_key: dict[tuple[str, date], dict[str, set[float]]] = {}
    for row in wanted.iter_rows(named=True):
        factors = candidate_factors(row)
        if not factors:
            continue
        bucket = by_key.setdefault(
            (row["symbol"], row["ex_date"]), {"SPLIT": set(), "BONUS": set()}
        )
        bucket[row["action_type"]].update(factors)
    for (symbol, ex_date), bucket in by_key.items():
        combined: set[float] = set(bucket["SPLIT"]) | set(bucket["BONUS"])
        # When both a SPLIT and a BONUS share an ex-date, include their product
        # (s * b) so _best_factor can match the compounded price drop.
        for s in bucket["SPLIT"]:
            for b in bucket["BONUS"]:
                prod = round(s * b, 6)
                if MIN_FACTOR <= prod <= MAX_FACTOR:
                    combined.add(prod)
        rows.append({"symbol": symbol, "ex_date": ex_date, "factors": sorted(combined)})
    return pl.DataFrame(
        rows,
        schema={"symbol": pl.Utf8, "ex_date": pl.Date, "factors": pl.List(pl.Float64)},
    )


def _best_factor(factors: list[float], observed_ratio: float) -> float | None:
    """The candidate whose implied move best matches the observed ratio, if close enough."""
    best, best_err = None, math.log(1 + TOLERANCE)
    for factor in factors:
        err = abs(math.log(observed_ratio * factor))
        if err <= best_err:
            best, best_err = factor, err
    return best


def apply_adjustments(
    prices: pl.DataFrame, events: pl.DataFrame
) -> tuple[pl.DataFrame, AdjustmentReport]:
    """Add ``adj_close`` to ``prices`` (columns symbol, trade_date, close).

    adj_close(t) = close(t) / product of factors of events effective after t,
    so the most recent price is unchanged and history is scaled onto it.
    """
    report = AdjustmentReport()
    prices = prices.sort(["symbol", "trade_date"])
    if events.is_empty():
        return prices.with_columns(pl.col("close").alias("adj_close")), report

    symbols = sorted(set(events["symbol"].to_list()))
    affected = prices.filter(pl.col("symbol").is_in(symbols))
    by_symbol = {
        keys[0]: frame for keys, frame in affected.group_by(["symbol"], maintain_order=True)
    }
    adjusted_parts: list[pl.DataFrame] = []
    for sym, frame in by_symbol.items():
        dates = frame["trade_date"].to_list()
        closes = frame["close"].to_list()
        divisor = [1.0] * len(dates)
        for event in events.filter(pl.col("symbol") == sym).sort("ex_date").iter_rows(named=True):
            idx = next((i for i, d in enumerate(dates) if d >= event["ex_date"]), None)
            if idx is None:
                report.rejected.append((sym, event["ex_date"], "ex-date after last price"))
                continue
            if idx == 0:
                report.rejected.append((sym, event["ex_date"], "no earlier price to compare"))
                continue
            prev, cur = closes[idx - 1], closes[idx]
            if not prev or not cur:
                report.rejected.append((sym, event["ex_date"], "missing close around ex-date"))
                continue
            factor = _best_factor(event["factors"], cur / prev)
            if factor is None:
                report.rejected.append(
                    (
                        sym,
                        event["ex_date"],
                        f"price move {cur / prev:.3f} disagrees with {event['factors']}",
                    )
                )
                continue
            report.applied.append((sym, event["ex_date"], factor))
            for i in range(idx):
                divisor[i] *= factor
        adjusted_parts.append(
            frame.with_columns((pl.col("close") / pl.Series("divisor", divisor)).alias("adj_close"))
        )
    untouched = prices.filter(~pl.col("symbol").is_in(list(by_symbol))).with_columns(
        pl.col("close").alias("adj_close")
    )
    result = pl.concat([untouched, *adjusted_parts]).sort(["symbol", "trade_date"])
    return result, report
