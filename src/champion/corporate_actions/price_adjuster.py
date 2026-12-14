"""Price adjuster for applying corporate action adjustments to OHLC data.

This module applies computed adjustment factors to historical OHLC prices
to ensure price continuity across corporate action events.
"""

import re
from datetime import date
from pathlib import Path

import polars as pl


def apply_ca_adjustments(
    ohlc_df: pl.DataFrame,
    ca_factors: pl.DataFrame,
    price_columns: list[str] | None = None,
) -> pl.DataFrame:
    """Apply corporate action adjustments to OHLC prices.

    This function:
    1. Joins OHLC data with CA adjustment factors by symbol
    2. For each date, applies all CA adjustments from future dates
    3. Multiplies historical prices by cumulative adjustment factor

    Args:
        ohlc_df: DataFrame with OHLC data
            Required columns: symbol, trade_date, open, high, low, close
        ca_factors: DataFrame with adjustment factors
            Required columns: symbol, ex_date, cumulative_factor
        price_columns: List of price columns to adjust
            Defaults to ["open", "high", "low", "close", "prev_close", "settlement_price"]

    Returns:
        DataFrame with adjusted prices and adjustment metadata
            Added columns: adjustment_factor, adjustment_date
    """
    if price_columns is None:
        price_columns = [
            "OpnPric",
            "HghPric",
            "LwPric",
            "ClsPric",
            "PrvsClsgPric",
            "SttlmPric",
        ]

    # Handle empty DataFrames
    if ohlc_df.is_empty():
        return ohlc_df.with_columns(
            [
                pl.lit(1.0).alias("adjustment_factor"),
                pl.lit(None, dtype=pl.Date).alias("adjustment_date"),
            ]
        )

    if ca_factors.is_empty():
        # No adjustments to apply
        return ohlc_df.with_columns(
            [
                pl.lit(1.0).alias("adjustment_factor"),
                pl.lit(None, dtype=pl.Date).alias("adjustment_date"),
            ]
        )

    # Ensure TradDt is the column name (NSE format)
    trade_date_col = "TradDt" if "TradDt" in ohlc_df.columns else "trade_date"
    symbol_col = "TckrSymb" if "TckrSymb" in ohlc_df.columns else "symbol"

    # Join OHLC with CA factors
    # For each OHLC record, find all CA events that happened AFTER that date
    # and apply cumulative adjustment
    result = ohlc_df.join(
        ca_factors.select(
            [
                pl.col("symbol"),
                pl.col("ex_date"),
                pl.col("cumulative_factor"),
            ]
        ),
        left_on=symbol_col,
        right_on="symbol",
        how="left",
    )

    # Filter to only CA events after the trade date and compute adjustment
    # Apply the cumulative factor if ex_date > trade_date
    result = result.with_columns(
        [
            pl.when(pl.col("ex_date") > pl.col(trade_date_col))
            .then(pl.col("cumulative_factor"))
            .otherwise(pl.lit(1.0))
            .alias("ca_adjustment")
        ]
    )

    # Group by symbol and trade_date, take the product of all adjustments
    # (in case there are multiple CA events in the future)
    adjustment_agg = result.group_by([symbol_col, trade_date_col]).agg(
        [
            pl.col("ca_adjustment").product().alias("adjustment_factor"),
            pl.col("ex_date").max().alias("adjustment_date"),
        ]
    )

    # Join back to original OHLC
    adjusted = ohlc_df.join(
        adjustment_agg,
        on=[symbol_col, trade_date_col],
        how="left",
    )

    # Fill null adjustments with 1.0 (no adjustment)
    adjusted = adjusted.with_columns(
        [
            pl.col("adjustment_factor").fill_null(1.0),
        ]
    )

    # Apply adjustment to price columns
    # Divide prices by adjustment factor (since factor represents split/bonus)
    for col in price_columns:
        if col in adjusted.columns:
            adjusted = adjusted.with_columns(
                [(pl.col(col) / pl.col("adjustment_factor")).alias(col)]
            )

    return adjusted


def apply_ca_adjustments_simple(
    ohlc_df: pl.DataFrame,
    ca_factors: pl.DataFrame,
) -> pl.DataFrame:
    """Simplified CA adjustment that processes data chronologically.

    This approach:
    1. Sorts data by symbol and date
    2. For each symbol, applies adjustments going backward in time
    3. More efficient for large datasets

    Args:
        ohlc_df: DataFrame with OHLC data
        ca_factors: DataFrame with adjustment factors

    Returns:
        DataFrame with adjusted prices
    """
    if ohlc_df.is_empty() or ca_factors.is_empty():
        return ohlc_df.with_columns(
            [
                pl.lit(1.0).alias("adjustment_factor"),
                pl.lit(None, dtype=pl.Date).alias("adjustment_date"),
            ]
        )

    # Identify column names
    trade_date_col = "TradDt" if "TradDt" in ohlc_df.columns else "trade_date"
    symbol_col = "TckrSymb" if "TckrSymb" in ohlc_df.columns else "symbol"

    # Price columns to adjust
    price_cols = []
    for col in [
        "OpnPric",
        "HghPric",
        "LwPric",
        "ClsPric",
        "PrvsClsgPric",
        "SttlmPric",
    ]:
        if col in ohlc_df.columns:
            price_cols.append(col)

    # Create a mapping of ex_date to adjustment factor per symbol
    # This will be used to look up adjustments
    ca_lookup = ca_factors.select(
        [
            pl.col("symbol"),
            pl.col("ex_date"),
            pl.col("adjustment_factor"),
        ]
    )

    # Join OHLC with CA factors on symbol
    # Use asof join to find the most recent CA event for each date
    result = ohlc_df.sort([symbol_col, trade_date_col]).join_asof(
        ca_lookup.sort(["symbol", "ex_date"]),
        left_on=trade_date_col,
        right_on="ex_date",
        by_left=symbol_col,
        by_right="symbol",
        strategy="forward",  # Find next CA event
    )

    # Compute cumulative adjustment by taking product of all factors
    # from current date forward
    result = result.with_columns(
        [
            pl.col("adjustment_factor").fill_null(1.0),
            pl.col("ex_date").alias("adjustment_date"),
        ]
    )

    # Apply adjustments to price columns
    for col in price_cols:
        result = result.with_columns([(pl.col(col) / pl.col("adjustment_factor")).alias(col)])

    return result


def apply_adjustments(
    ohlc_df: pl.DataFrame,
    ca_factors_df: pl.DataFrame,
    columns: list[str] | None = None,
) -> pl.DataFrame:
    """Simplified wrapper for applying corporate action adjustments.

    Args:
        ohlc_df: DataFrame with OHLC data (normalized format with lowercase columns)
        ca_factors_df: DataFrame with adjustment factors
        columns: List of columns to adjust (default: ["open", "high", "low", "close"])

    Returns:
        DataFrame with adjusted prices
    """
    if columns is None:
        columns = ["open", "high", "low", "close"]

    # If empty data, return as is
    if ohlc_df.is_empty() or ca_factors_df.is_empty():
        return ohlc_df

    # Join OHLC with CA factors on symbol
    # For each trade date, we need to find all CA events that happened after
    result = ohlc_df.join(
        ca_factors_df.select(["symbol", "ex_date", "cumulative_factor"]),
        on="symbol",
        how="left",
    )

    # Apply adjustment only if ex_date > trade_date
    # Group by symbol and trade_date, take product of all applicable factors
    result = result.with_columns(
        pl.when(pl.col("ex_date") > pl.col("trade_date"))
        .then(pl.col("cumulative_factor"))
        .otherwise(1.0)
        .alias("adj_factor")
    )

    # Aggregate by symbol and trade_date to get final adjustment factor
    adjustment_agg = result.group_by(["symbol", "trade_date"]).agg(
        pl.col("adj_factor").product().alias("final_adjustment")
    )

    # Join back to original OHLC data
    adjusted_df = ohlc_df.join(adjustment_agg, on=["symbol", "trade_date"], how="left")

    # Fill null adjustments with 1.0
    adjusted_df = adjusted_df.with_columns(pl.col("final_adjustment").fill_null(1.0))

    # Apply adjustments to price columns
    for col in columns:
        if col in adjusted_df.columns:
            adjusted_df = adjusted_df.with_columns(
                (pl.col(col) / pl.col("final_adjustment")).alias(col)
            )

    # Drop the adjustment column
    adjusted_df = adjusted_df.drop("final_adjustment")

    return adjusted_df


def write_adjusted_ohlc(
    adjusted_df: pl.DataFrame,
    output_path: Path,
    trade_date: date,
) -> Path:
    """Write adjusted OHLC data to partitioned Parquet.

    Args:
        adjusted_df: DataFrame with adjusted OHLC data
        output_path: Base path for output
        trade_date: Trading date for partitioning

    Returns:
        Path to written file
    """
    # Create partition path: year=YYYY/month=MM/day=DD
    partition_path = (
        output_path
        / "normalized"
        / "equity_ohlc"
        / f"year={trade_date.year}"
        / f"month={trade_date.month:02d}"
        / f"day={trade_date.day:02d}"
    )
    partition_path.mkdir(parents=True, exist_ok=True)

    # Write to Parquet
    output_file = partition_path / "data.parquet"
    adjusted_df.write_parquet(
        output_file,
        compression="snappy",
        use_pyarrow=True,
    )

    return output_file


_SPLIT_FV_PATTERN = re.compile(
    r"from\s+r[se]\.?\s*(\d+(?:\.\d+)?)\s*/?-?.*?to\s+(?:r[se]\.?)\s*(\d+(?:\.\d+)?)",
    re.IGNORECASE,
)
_BONUS_RATIO_PATTERN = re.compile(
    r"bonus\s*(\d+)\s*:\s*(\d+)",
    re.IGNORECASE,
)
_COMMON_CA_FACTORS = (1.2, 1.25, 1.333333, 1.5, 2.0, 2.5, 3.0, 4.0, 5.0, 10.0, 20.0)


def parse_split_bonus_factor_from_purpose(
    purpose: str | None,
    action_type: str | None = None,
) -> float:
    """Infer split/bonus price adjustment factor from a corporate action purpose string.

    Args:
        purpose: Raw NSE corporate action purpose string.
        action_type: Optional action type (e.g. ``SPLIT``, ``BONUS``).

    Returns:
        Multiplicative divisor (>= 1.0) to apply to pre-ex-date prices, or ``1.0``
        when no valid split/bonus ratio is present.
    """
    if not purpose:
        return 1.0

    factor = 1.0
    fv_match = _SPLIT_FV_PATTERN.search(purpose)
    if fv_match:
        old_fv = float(fv_match.group(1))
        new_fv = float(fv_match.group(2))
        if old_fv > 0 and new_fv > 0 and old_fv != new_fv:
            factor *= old_fv / new_fv

    bonus_match = _BONUS_RATIO_PATTERN.search(purpose)
    if bonus_match:
        new_shares = float(bonus_match.group(1))
        existing_shares = float(bonus_match.group(2))
        if new_shares > 0 and existing_shares > 0:
            factor *= (existing_shares + new_shares) / existing_shares

    # Avoid treating pure dividend strings as splits when no split/bonus ratio was found
    if factor == 1.0 and action_type == "SPLIT":
        return 1.0

    return factor


def _to_polars_date_expr(col_name: str, dtype: pl.DataType) -> pl.Expr:
    """Convert Int64 YYYYMMDD, Utf8, or Date columns to pl.Date."""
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


def build_split_bonus_factors(
    ca_df: pl.DataFrame,
    ohlc_df: pl.DataFrame | None = None,
) -> pl.DataFrame:
    """Build per-(symbol, ex_date) split/bonus adjustment and backward cumulative factors.

    Handles real NSE corporate action quirks:
    - Parses face-value split and bonus ratios from ``purpose`` when ``adjustment_factor == 1.0``.
    - Deduplicates repeated rows for the same ``(symbol, ex_date, action_type)``.
    - Optionally infers missing factors from ``prev_close / open`` on ``ex_date`` when ``ohlc_df`` is provided.
    - Computes true backward ``cumulative_factor`` (product of future events, without double-counting).
    """
    empty_schema = {
        "symbol": pl.Utf8,
        "ex_date": pl.Date,
        "event_factor": pl.Float64,
        "cumulative_factor": pl.Float64,
    }
    if ca_df.is_empty():
        return pl.DataFrame(schema=empty_schema)

    sb = ca_df.filter(pl.col("action_type").is_in(["SPLIT", "BONUS"]))
    if sb.is_empty():
        return pl.DataFrame(schema=empty_schema)

    ex_date_dtype = sb.schema["ex_date"]
    sb = sb.with_columns(_to_polars_date_expr("ex_date", ex_date_dtype).alias("ex_date")).filter(
        pl.col("symbol").is_not_null() & pl.col("ex_date").is_not_null()
    )

    purposes = sb["purpose"].to_list() if "purpose" in sb.columns else [None] * len(sb)
    types = sb["action_type"].to_list()
    raw_factors = (
        sb["adjustment_factor"].to_list() if "adjustment_factor" in sb.columns else [1.0] * len(sb)
    )

    resolved_factors: list[float] = []
    for raw_f, purpose, atype in zip(raw_factors, purposes, types, strict=True):
        parsed = parse_split_bonus_factor_from_purpose(purpose, atype)
        if raw_f is not None and raw_f > 1.0001:
            # Prefer parsed ratio if purpose clearly gives a valid ratio and raw_f wasn't already combined
            resolved_factors.append(float(raw_f))
        elif parsed > 1.0001:
            resolved_factors.append(parsed)
        else:
            resolved_factors.append(1.0)

    sb = sb.with_columns(pl.Series("event_factor", resolved_factors, dtype=pl.Float64))

    # Deduplicate same event scraped multiple times; keep max factor per (symbol, ex_date, action_type)
    sb_dedup = sb.group_by(["symbol", "ex_date", "action_type"]).agg(
        pl.col("event_factor").max().alias("event_factor")
    )
    # Combine distinct action types on the same ex_date multiplicatively
    events = sb_dedup.group_by(["symbol", "ex_date"]).agg(
        pl.col("event_factor").product().alias("event_factor")
    )

    # Optional OHLC fallback for unparsed split/bonus events (event_factor == 1.0)
    if ohlc_df is not None and not ohlc_df.is_empty() and "prev_close" in ohlc_df.columns:
        unresolved = events.filter(pl.col("event_factor") <= 1.0001)
        if not unresolved.is_empty():
            td_col = "trade_date"
            ohlc_dates = ohlc_df.select(
                [
                    pl.col("symbol"),
                    _to_polars_date_expr(td_col, ohlc_df.schema[td_col]).alias("ex_date"),
                    pl.col("prev_close").cast(pl.Float64),
                    pl.col("open").cast(pl.Float64),
                ]
            ).filter((pl.col("prev_close") > 0) & (pl.col("open") > 0))
            joined = unresolved.join(ohlc_dates, on=["symbol", "ex_date"], how="left")
            inferred_list: list[float] = []
            for ratio in (joined["prev_close"] / joined["open"]).to_list():
                if ratio is not None and 1.25 <= ratio <= 25.0:
                    nearest = min(_COMMON_CA_FACTORS, key=lambda c: abs(c - ratio))
                    if abs(nearest - ratio) / nearest <= 0.12:
                        inferred_list.append(nearest)
                    else:
                        inferred_list.append(1.0)
                else:
                    inferred_list.append(1.0)
            inferred_df = joined.select(["symbol", "ex_date"]).with_columns(
                pl.Series("inferred_factor", inferred_list, dtype=pl.Float64)
            )
            events = (
                events.join(inferred_df, on=["symbol", "ex_date"], how="left")
                .with_columns(
                    pl.when(pl.col("event_factor") <= 1.0001)
                    .then(pl.col("inferred_factor").fill_null(1.0))
                    .otherwise(pl.col("event_factor"))
                    .alias("event_factor")
                )
                .drop("inferred_factor")
            )

    events = events.filter(pl.col("event_factor") > 1.0001)
    if events.is_empty():
        return pl.DataFrame(schema=empty_schema)

    # Sort descending by ex_date per symbol so cumulative_factor at ex_date includes
    # this event and all subsequent future events.
    events = events.sort(["symbol", "ex_date"], descending=[False, True]).with_columns(
        pl.col("event_factor").cum_prod().over("symbol").alias("cumulative_factor")
    )
    return events


def apply_split_bonus_adjustments(
    ohlc_df: pl.DataFrame,
    ca_df: pl.DataFrame,
    price_columns: list[str] | None = None,
    adjust_volume: bool = True,
) -> pl.DataFrame:
    """Apply split and bonus adjustments to historical OHLC prices and volume.

    Every row with ``trade_date < ex_date`` is divided by the cumulative product of
    all future split/bonus factors for that symbol, ensuring continuous backward-adjusted
    price series as of the latest date in the dataset.
    """
    if price_columns is None:
        price_columns = [
            "open",
            "high",
            "low",
            "close",
            "prev_close",
            "last_price",
            "settlement_price",
        ]

    if ohlc_df.is_empty():
        return ohlc_df

    factors = build_split_bonus_factors(ca_df, ohlc_df=ohlc_df)
    if factors.is_empty():
        return ohlc_df.with_columns(pl.lit(1.0).alias("ca_adjustment_factor"))

    td_dtype = ohlc_df.schema["trade_date"]
    work = ohlc_df.with_columns(_to_polars_date_expr("trade_date", td_dtype).alias("_trade_dt"))

    # Shift ex_date back by 1 day so strategy="forward" matches strictly trade_date < ex_date
    lookup = (
        factors.select(["symbol", "ex_date", "cumulative_factor"])
        .with_columns((pl.col("ex_date") - pl.duration(days=1)).alias("_lookup_dt"))
        .sort(["symbol", "_lookup_dt"])
    )

    adjusted = (
        work.sort(["symbol", "_trade_dt"])
        .join_asof(
            lookup,
            left_on="_trade_dt",
            right_on="_lookup_dt",
            by="symbol",
            strategy="forward",
        )
        .with_columns(pl.col("cumulative_factor").fill_null(1.0).alias("ca_adjustment_factor"))
        .drop(["_trade_dt", "_lookup_dt", "ex_date", "cumulative_factor"])
    )

    exprs = [
        (pl.col(col) / pl.col("ca_adjustment_factor")).alias(col)
        for col in price_columns
        if col in adjusted.columns
    ]
    if adjust_volume and "volume" in adjusted.columns:
        exprs.append(
            (pl.col("volume").cast(pl.Float64) * pl.col("ca_adjustment_factor")).alias("volume")
        )

    if exprs:
        adjusted = adjusted.with_columns(exprs)

    return adjusted
