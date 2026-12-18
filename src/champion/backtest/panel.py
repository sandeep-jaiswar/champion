"""Point-in-time data for factor backtests.

Builds, for each historical rebalance date, the same factor snapshot that
``factors_flow`` produces for today, using only information that existed then:

* prices are split/bonus adjusted for returns, but valuation uses the raw
  price of that day against per-share figures as reported;
* a filing is visible only from its ``filing_date``;
* the ranking universe is whatever traded and was liquid on that date, so
  names that later delisted are still eligible (when their prices were kept).

Everything expensive is cached on disk, keyed by the data and code versions.
"""

from __future__ import annotations

import hashlib
from bisect import bisect_right
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import pandas as pd
import polars as pl

from champion.research import adjustments, factors

CACHE_DIR = Path("data/research/cache")
HISTORY_DAYS = 460  # price lookback needed by the factor functions


@dataclass
class PricePanel:
    """Daily EQ prices: adjusted (returns) and raw (valuation), long form plus per-symbol arrays."""

    adjusted_wide: pd.DataFrame  # index trade_date (Timestamp), columns symbol
    series: dict[str, dict[str, Any]]  # symbol -> dates(list[date]), adj, raw, value, isin
    trade_dates: list[date]
    adjustments_applied: int
    adjustments_rejected: int


def _hash_files(*paths: Path) -> str:
    h = hashlib.sha1()
    for p in paths:
        h.update(p.read_bytes())
    return h.hexdigest()[:10]


def code_version() -> str:
    """Changes whenever factor, adjustment, or panel logic changes, invalidating caches."""
    return _hash_files(Path(factors.__file__), Path(adjustments.__file__), Path(__file__))


def load_price_panel(client: Any, start: date, end: date) -> PricePanel:
    """Adjusted + raw daily closes for NSE EQ-series stocks."""
    lo = start - timedelta(days=HISTORY_DAYS)
    frame = client.query_df(
        "SELECT TckrSymb AS symbol, TradDt AS trade_date, "
        "argMax(HghPric, ingest_time) AS high, argMax(LwPric, ingest_time) AS low, "
        "argMax(ClsPric, ingest_time) AS close, argMax(TtlTrfVal, ingest_time) AS value, "
        "argMax(TtlNbOfTxsExctd, ingest_time) AS trades, argMax(ISIN, ingest_time) AS isin "
        "FROM normalized_equity_ohlc WHERE SctySrs = 'EQ' AND ClsPric IS NOT NULL AND ClsPric > 0 "
        "AND TradDt BETWEEN {lo:Date} AND {hi:Date} GROUP BY TckrSymb, TradDt",
        parameters={"lo": lo, "hi": end},
    )
    px = pl.from_pandas(frame).with_columns(pl.col("trade_date").cast(pl.Date))
    px = px.filter(pl.col("isin").str.starts_with("INE"))  # company shares only
    event_rows = client.query(
        "SELECT symbol, ex_date, action_type, adjustment_factor, split_old_shares, split_new_shares, "
        "bonus_new_shares, bonus_existing, purpose FROM corporate_actions "
        "WHERE action_type IN ('SPLIT', 'BONUS') AND ex_date >= {lo:Date}",
        parameters={"lo": lo},
    ).result_rows
    cols = [
        "symbol",
        "ex_date",
        "action_type",
        "adjustment_factor",
        "split_old_shares",
        "split_new_shares",
        "bonus_new_shares",
        "bonus_existing",
        "purpose",
    ]
    events = adjustments.build_events(
        pl.DataFrame(event_rows, schema=cols, orient="row", infer_schema_length=None)
    )
    adjusted, report = adjustments.apply_adjustments(
        px.select("symbol", "trade_date", "close"), events
    )
    px = (
        px.sort(["symbol", "trade_date"])
        .join(
            adjusted.select("symbol", "trade_date", "adj_close"),
            on=["symbol", "trade_date"],
            how="left",
            coalesce=True,
        )
        .with_columns(
            (pl.col("high") * (pl.col("adj_close") / pl.col("close"))).alias("adj_high"),
            (pl.col("low") * (pl.col("adj_close") / pl.col("close"))).alias("adj_low"),
        )
    )
    series: dict[str, dict[str, Any]] = {}
    for keys, g in px.group_by(["symbol"], maintain_order=True):
        series[keys[0]] = {
            "dates": g["trade_date"].to_list(),
            "adj": g["adj_close"].to_numpy(),
            "raw": g["close"].to_numpy(),
            "high": g["adj_high"].to_list(),
            "low": g["adj_low"].to_list(),
            "value": g["value"].to_list(),
            "trades": g["trades"].to_list(),
        }
    wide = (
        px.select("symbol", "trade_date", "adj_close")
        .to_pandas()
        .pivot(index="trade_date", columns="symbol", values="adj_close")
    )
    wide.index = pd.to_datetime(wide.index)
    wide = wide.sort_index()
    dates = [d.date() for d in wide.index]
    return PricePanel(wide, series, dates, len(report.applied), len(report.rejected))


def month_end_dates(
    trade_dates: Iterable[date], start: date, end: date, every_months: int = 1
) -> list[date]:
    """Last trading day of each ``every_months``-th month inside [start, end]."""
    last: dict[tuple[int, int], date] = {}
    for d in trade_dates:
        if start <= d <= end:
            last[(d.year, d.month)] = d
    ordered = [last[k] for k in sorted(last)]
    return ordered[::every_months]


def _group_rows(
    rows: list[tuple], cols: list[str], key: str = "symbol"
) -> dict[str, list[dict[str, Any]]]:
    grouped: dict[str, list[dict[str, Any]]] = {}
    for row in rows:
        rec = dict(zip(cols, row, strict=True))
        grouped.setdefault(rec[key], []).append(rec)
    return grouped


FIN_COLS = [
    "symbol",
    "period_end_date",
    "statement_type",
    "period_type",
    "filing_date",
    "revenue_from_operations",
    "profit_loss_for_period",
    "basic_earnings_loss_per_share_from_continuing_operations",
    "operating_margin",
    "net_margin",
    "equity",
    "debt_to_equity_ratio",
    "paid_up_value_of_equity_share_capital",
    "face_value_of_equity_share_capital",
]
OWN_COLS = ["symbol", "quarter_end_date", "filing_date", "promoter_shareholding_percent"]


def load_fundamentals(
    client: Any,
) -> tuple[dict[str, list[dict[str, Any]]], dict[str, list[dict[str, Any]]]]:
    fin = client.query(
        f"SELECT {', '.join(FIN_COLS)} FROM quarterly_financials FINAL "
        "WHERE period_type = 'QUARTERLY' AND filing_date IS NOT NULL"
    ).result_rows
    own = client.query(
        f"SELECT {', '.join(OWN_COLS)} FROM shareholding_pattern FINAL "
        "WHERE promoter_shareholding_percent IS NOT NULL"
    ).result_rows
    return _group_rows(fin, FIN_COLS), _group_rows(own, OWN_COLS)


def snapshot_at(
    as_of: date,
    panel: PricePanel,
    fin: dict[str, list[dict[str, Any]]],
    own: dict[str, list[dict[str, Any]]],
) -> pl.DataFrame:
    """The factor snapshot as it would have been computed on ``as_of`` close."""
    prices: list[dict[str, Any]] = []
    fundamentals: list[dict[str, Any]] = []
    ownership: list[dict[str, Any]] = []
    for symbol, s in panel.series.items():
        idx = bisect_right(s["dates"], as_of)  # rows up to and including as_of
        if idx == 0 or s["dates"][idx - 1] != as_of:
            continue  # did not trade that day: cannot be ranked
        lo = max(0, idx - 300)
        rec = factors.price_factors(
            symbol,
            s["dates"][lo:idx],
            s["adj"][lo:idx].tolist(),
            s["value"][lo:idx],
            high=s["high"][lo:idx] if "high" in s else None,
            low=s["low"][lo:idx] if "low" in s else None,
            num_trades=s["trades"][lo:idx] if "trades" in s else None,
        )
        rec["is_equity"] = True
        prices.append(rec)
        if symbol in fin:
            fundamentals.append(
                factors.fundamental_factors(symbol, fin[symbol], float(s["raw"][idx - 1]), as_of)
            )
        if symbol in own:
            ownership.append(factors.ownership_factors(symbol, own[symbol], as_of))
    return factors.assemble_snapshot(as_of, prices, fundamentals, ownership, {})


def build_factor_history(
    client: Any, start: date, end: date, every_months: int = 1, use_cache: bool = True
) -> tuple[pl.DataFrame, PricePanel]:
    """Snapshots for every rebalance date in [start, end]. Returns (history, price panel)."""
    panel = load_price_panel(client, start, end)
    data_through = panel.trade_dates[-1]
    key = f"{start}_{end}_{every_months}_{data_through}_{code_version()}"
    cache = CACHE_DIR / f"factor_history_{hashlib.sha1(key.encode()).hexdigest()[:12]}.parquet"
    if use_cache and cache.exists():
        return pl.read_parquet(cache), panel
    fin, own = load_fundamentals(client)
    frames = [
        snapshot_at(d, panel, fin, own)
        for d in month_end_dates(panel.trade_dates, start, end, every_months)
    ]
    history = pl.concat([f for f in frames if not f.is_empty()], how="diagonal_relaxed")
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    history.write_parquet(cache)
    return history, panel


def numeric_columns(frame: pl.DataFrame) -> list[str]:
    return [c for c, t in frame.schema.items() if t.is_numeric()]


__all__ = [
    "PricePanel",
    "build_factor_history",
    "code_version",
    "load_price_panel",
    "month_end_dates",
    "snapshot_at",
]
