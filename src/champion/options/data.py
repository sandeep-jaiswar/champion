"""Point-in-time market state loader for options analysis from the Champion lake."""

from __future__ import annotations

import glob
import math
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import polars as pl


@dataclass(frozen=True)
class UnderlyingSpec:
    """Exchange contract specification for an NSE F&O index underlying."""

    symbol: str
    index_name: str
    strike_step: float
    lot_size: int


UNDERLYING_SPECS: dict[str, UnderlyingSpec] = {
    "NIFTY": UnderlyingSpec(
        symbol="NIFTY",
        index_name="Nifty 50",
        strike_step=50.0,
        lot_size=75,
    ),
    "BANKNIFTY": UnderlyingSpec(
        symbol="BANKNIFTY",
        index_name="Nifty Bank",
        strike_step=100.0,
        lot_size=30,
    ),
}

OPTION_FEATURES: list[str] = [
    "vix",
    "vix_chg_5d",
    "vix_chg_20d",
    "vix_pct_rank_60d",
    "vix_pct_rank_252d",
    "iv_proxy",
    "rv_5d",
    "rv_20d",
    "rv_60d",
    "parkinson_vol_20d",
    "vol_ratio_5_20",
    "vol_ratio_20_60",
    "vrp_20d",
    "vrp_60d",
    "vrp_z_60d",
    "ret_1d",
    "ret_5d",
    "ret_20d",
    "ret_60d",
    "dist_sma_20",
    "dist_sma_50",
    "dist_sma_200",
    "rsi_14",
    "atr_pct_14",
    "risk_free_rate",
    "usdinr_ret_20d",
    "rel_bank_nifty_20d",
    "breadth_adv_pct",
    "median_deliv_pct",
]


def _read_index_series(data_dir: Path, index_names: set[str]) -> pd.DataFrame:
    """Load daily OHLCV/valuation for requested indices from bronze ``index_close_all``."""
    pattern = str(data_dir / "bronze" / "financeindia" / "index_close_all" / "**" / "*.parquet")
    files = sorted(glob.glob(pattern, recursive=True))
    if not files:
        raise FileNotFoundError(f"No index_close_all parquet files found under {data_dir}")

    wanted = {n.lower() for n in index_names}
    frames: list[pl.DataFrame] = []
    cols = [
        "Index Name",
        "Index Date",
        "Open Index Value",
        "High Index Value",
        "Low Index Value",
        "Closing Index Value",
        "P/E",
        "P/B",
    ]
    for path in files:
        schema = pl.read_parquet_schema(path)
        avail = [c for c in cols if c in schema]
        if "Index Name" not in avail or "Closing Index Value" not in avail:
            continue
        df = pl.read_parquet(path, columns=avail, hive_partitioning=False)
        df = df.filter(pl.col("Index Name").str.to_lowercase().is_in(wanted))
        if not df.is_empty():
            frames.append(df)

    if not frames:
        raise ValueError(f"Requested indices {sorted(index_names)} not found in index_close_all")

    raw = pl.concat(frames, how="diagonal_relaxed")
    pdf = raw.to_pandas()
    pdf["trade_date"] = pd.to_datetime(pdf["Index Date"], format="%d-%m-%Y", errors="coerce")
    pdf = pdf.dropna(subset=["trade_date"])
    for num_col in (
        "Open Index Value",
        "High Index Value",
        "Low Index Value",
        "Closing Index Value",
        "P/E",
        "P/B",
    ):
        if num_col in pdf.columns:
            pdf[num_col] = pd.to_numeric(pdf[num_col], errors="coerce")
        else:
            pdf[num_col] = np.nan
    pdf["index_key"] = pdf["Index Name"].str.strip().str.lower()
    pdf = (
        pdf.sort_values(["index_key", "trade_date"])
        .drop_duplicates(subset=["index_key", "trade_date"], keep="last")
        .reset_index(drop=True)
    )
    return pdf


def _read_macro_pivot(data_dir: Path) -> pd.DataFrame:
    """Load daily/latest macro series needed for option pricing and regime features."""
    pattern = str(data_dir / "macro" / "**" / "*.parquet")
    files = sorted(glob.glob(pattern, recursive=True))
    if not files:
        return pd.DataFrame(columns=["trade_date"])

    frames: list[pl.DataFrame] = []
    wanted = {"GSEC_10Y_YIELD", "INTERBANK_CALL_RATE", "USD_INR_EXCHANGE_RATE", "CPI_INFLATION_YOY"}
    for path in files:
        schema = pl.read_parquet_schema(path)
        if (
            "indicator_code" not in schema
            or "indicator_date" not in schema
            or "value" not in schema
        ):
            continue
        df = pl.read_parquet(
            path,
            columns=["indicator_date", "indicator_code", "value"],
            hive_partitioning=False,
        ).filter(pl.col("indicator_code").is_in(wanted))
        if not df.is_empty():
            frames.append(df)

    if not frames:
        return pd.DataFrame(columns=["trade_date"])

    pdf = pl.concat(frames, how="diagonal_relaxed").to_pandas()
    pdf["trade_date"] = pd.to_datetime(pdf["indicator_date"], errors="coerce")
    pdf["value"] = pd.to_numeric(pdf["value"], errors="coerce")
    pdf = pdf.dropna(subset=["trade_date", "value"])
    cpi_mask = pdf["indicator_code"].eq("CPI_INFLATION_YOY")
    pdf.loc[cpi_mask, "trade_date"] += pd.offsets.MonthBegin(1)
    piv = (
        pdf.sort_values("trade_date")
        .drop_duplicates(subset=["trade_date", "indicator_code"], keep="last")
        .pivot(index="trade_date", columns="indicator_code", values="value")
        .sort_index()
        .reset_index()
    )
    return piv


def _read_delivery_breadth(data_dir: Path) -> pd.DataFrame:
    """Compute daily market breadth (% advancers) and median delivery % from delivery_bhavcopy."""
    pattern = str(data_dir / "bronze" / "financeindia" / "delivery_bhavcopy" / "**" / "*.parquet")
    files = sorted(glob.glob(pattern, recursive=True))
    if not files:
        return pd.DataFrame(columns=["trade_date", "breadth_adv_pct", "median_deliv_pct"])

    rows: list[dict[str, Any]] = []
    for path in files:
        schema = pl.read_parquet_schema(path)
        needed = {"SERIES", "PREV_CLOSE", "CLOSE_PRICE", "DELIV_PER"}
        if not needed.issubset(set(schema)):
            continue
        df = (
            pl.read_parquet(path, columns=list(needed), hive_partitioning=False)
            .filter(pl.col("SERIES") == "EQ")
            .with_columns(
                pl.col("PREV_CLOSE").cast(pl.Float64, strict=False),
                pl.col("CLOSE_PRICE").cast(pl.Float64, strict=False),
                pl.col("DELIV_PER").cast(pl.Float64, strict=False),
            )
            .filter(
                pl.col("PREV_CLOSE").is_not_null()
                & (pl.col("PREV_CLOSE") > 0)
                & pl.col("CLOSE_PRICE").is_not_null()
            )
        )
        if df.is_empty():
            continue
        # Extract date from parent partition directory trade_date=YYYY-MM-DD
        parent = Path(path).parent.name
        if not parent.startswith("trade_date="):
            continue
        dt_str = parent.split("=", 1)[1]
        adv_val = df["CLOSE_PRICE"].gt(df["PREV_CLOSE"]).mean()
        adv = float(adv_val) if isinstance(adv_val, int | float) else 0.5
        deliv = df["DELIV_PER"].drop_nulls()
        med_val = deliv.median() if len(deliv) > 0 else None
        med_deliv = float(med_val) if isinstance(med_val, int | float) else np.nan
        rows.append(
            {
                "trade_date": pd.Timestamp(dt_str),
                "breadth_adv_pct": adv,
                "median_deliv_pct": med_deliv,
            }
        )

    if not rows:
        return pd.DataFrame(columns=["trade_date", "breadth_adv_pct", "median_deliv_pct"])
    return (
        pd.DataFrame(rows)
        .groupby("trade_date", as_index=False)
        .agg({"breadth_adv_pct": "mean", "median_deliv_pct": "median"})
        .sort_values("trade_date")
        .reset_index(drop=True)
    )


def _rsi(series: pd.Series, period: int = 14) -> pd.Series:
    delta = series.diff()
    gain = delta.clip(lower=0.0).rolling(period, min_periods=period).mean()
    loss = (-delta.clip(upper=0.0)).rolling(period, min_periods=period).mean()
    rs = gain / loss.replace(0.0, np.nan)
    result = 100.0 - (100.0 / (1.0 + rs))
    rising = (gain > 0) & (loss == 0)
    flat = (gain == 0) & (loss == 0)
    result = result.mask(rising, 100.0).mask(flat, 50.0)
    return result


def build_options_panel_from_frames(
    *,
    spot_df: pd.DataFrame,
    vix_df: pd.DataFrame,
    peer_df: pd.DataFrame | None = None,
    macro_df: pd.DataFrame | None = None,
    breadth_df: pd.DataFrame | None = None,
    symbol: str = "NIFTY",
    horizon_days: int = 5,
) -> pd.DataFrame:
    """Build point-in-time options features and forward targets from prepared DataFrames.

    Pure function over DataFrames so unit tests can exercise the full feature,
    VRP, and forward-target logic without reading files from disk.
    """
    df = spot_df.sort_values("trade_date").drop_duplicates("trade_date").copy()
    df["trade_date"] = pd.to_datetime(df["trade_date"])
    df["spot"] = pd.to_numeric(df["close"], errors="coerce")
    df["high"] = pd.to_numeric(df.get("high", df["spot"]), errors="coerce").fillna(df["spot"])
    df["low"] = pd.to_numeric(df.get("low", df["spot"]), errors="coerce").fillna(df["spot"])
    df = df.dropna(subset=["spot"]).reset_index(drop=True)

    vix = (
        vix_df.sort_values("trade_date")
        .drop_duplicates("trade_date")[["trade_date", "close"]]
        .rename(columns={"close": "vix_pct"})
    )
    vix["trade_date"] = pd.to_datetime(vix["trade_date"])
    vix["vix_pct"] = pd.to_numeric(vix["vix_pct"], errors="coerce")
    df = df.merge(vix, on="trade_date", how="left")
    df["vix_pct"] = df["vix_pct"].ffill()
    df["vix"] = df["vix_pct"] / 100.0

    log_ret = pd.Series(np.log(df["spot"] / df["spot"].shift(1)), index=df.index, dtype="float64")
    df["ret_1d"] = df["spot"].pct_change(1)
    df["ret_5d"] = df["spot"].pct_change(5)
    df["ret_20d"] = df["spot"].pct_change(20)
    df["ret_60d"] = df["spot"].pct_change(60)

    ann = math.sqrt(252.0)
    df["rv_5d"] = log_ret.rolling(5, min_periods=5).std() * ann
    df["rv_20d"] = log_ret.rolling(20, min_periods=20).std() * ann
    df["rv_60d"] = log_ret.rolling(60, min_periods=60).std() * ann

    # Parkinson range volatility (captures intraday range expansion)
    hl_ratio = np.log((df["high"] / df["low"]).clip(lower=1.0))
    parkinson_var = pd.Series(
        (hl_ratio**2) / (4.0 * math.log(2.0)), index=df.index, dtype="float64"
    )
    df["parkinson_vol_20d"] = np.sqrt(parkinson_var.rolling(20, min_periods=20).mean()) * ann

    df["vol_ratio_5_20"] = df["rv_5d"] / df["rv_20d"].replace(0.0, np.nan)
    df["vol_ratio_20_60"] = df["rv_20d"] / df["rv_60d"].replace(0.0, np.nan)

    # Peer index ratio (for BankNifty vs Nifty relative trend and IV scaling)
    if peer_df is not None and not peer_df.empty:
        peer = (
            peer_df.sort_values("trade_date")
            .drop_duplicates("trade_date")[["trade_date", "close"]]
            .rename(columns={"close": "peer_close"})
        )
        peer["trade_date"] = pd.to_datetime(peer["trade_date"])
        peer["peer_close"] = pd.to_numeric(peer["peer_close"], errors="coerce")
        df = df.merge(peer, on="trade_date", how="left")
        df["peer_close"] = df["peer_close"].ffill()
        peer_log_ret = pd.Series(
            np.log(df["peer_close"] / df["peer_close"].shift(1)), index=df.index, dtype="float64"
        )
        peer_rv_60d = peer_log_ret.rolling(60, min_periods=40).std() * ann
        if symbol.upper() == "BANKNIFTY":
            vol_ratio = (
                (df["rv_60d"] / peer_rv_60d.replace(0.0, np.nan)).clip(0.85, 1.55).fillna(1.15)
            )
            df["iv_proxy"] = df["vix"] * vol_ratio
            df["rel_bank_nifty_20d"] = df["ret_20d"] - df["peer_close"].pct_change(20)
        else:
            df["iv_proxy"] = df["vix"]
            df["rel_bank_nifty_20d"] = df["peer_close"].pct_change(20) - df["ret_20d"]
    else:
        df["iv_proxy"] = df["vix"]
        df["rel_bank_nifty_20d"] = 0.0

    df["vix_chg_5d"] = df["vix"] - df["vix"].shift(5)
    df["vix_chg_20d"] = df["vix"] - df["vix"].shift(20)
    df["vix_pct_rank_60d"] = df["vix"].rolling(60, min_periods=30).rank(pct=True)
    df["vix_pct_rank_252d"] = df["vix"].rolling(252, min_periods=60).rank(pct=True)

    df["vrp_20d"] = df["iv_proxy"] - df["rv_20d"]
    df["vrp_60d"] = df["iv_proxy"] - df["rv_60d"]
    vrp_mean = df["vrp_20d"].rolling(60, min_periods=30).mean()
    vrp_std = df["vrp_20d"].rolling(60, min_periods=30).std().replace(0.0, np.nan)
    df["vrp_z_60d"] = (df["vrp_20d"] - vrp_mean) / vrp_std

    for win in (20, 50, 200):
        sma = df["spot"].rolling(win, min_periods=max(win // 2, 10)).mean()
        df[f"dist_sma_{win}"] = df["spot"] / sma - 1.0
    df["rsi_14"] = _rsi(df["spot"], 14)

    prev_close = df["spot"].shift(1)
    tr = pd.concat(
        [
            df["high"] - df["low"],
            (df["high"] - prev_close).abs(),
            (df["low"] - prev_close).abs(),
        ],
        axis=1,
    ).max(axis=1)
    df["atr_pct_14"] = tr.rolling(14, min_periods=14).mean() / df["spot"]

    # Point-in-time macro join (backward asof only -> zero look-ahead)
    if macro_df is not None and not macro_df.empty and "trade_date" in macro_df.columns:
        m = macro_df.sort_values("trade_date").copy()
        m["trade_date"] = pd.to_datetime(m["trade_date"])
        df = df.sort_values("trade_date").reset_index(drop=True)
        for col in (
            "GSEC_10Y_YIELD",
            "INTERBANK_CALL_RATE",
            "USD_INR_EXCHANGE_RATE",
            "CPI_INFLATION_YOY",
        ):
            if col in m.columns:
                series = (
                    m[["trade_date", col]]
                    .dropna(subset=[col])
                    .drop_duplicates("trade_date", keep="last")
                )
                df = pd.merge_asof(
                    df, series.sort_values("trade_date"), on="trade_date", direction="backward"
                )
        gsec_col = (
            df["GSEC_10Y_YIELD"]
            if "GSEC_10Y_YIELD" in df.columns
            else pd.Series(np.nan, index=df.index)
        )
        call_col = (
            df["INTERBANK_CALL_RATE"]
            if "INTERBANK_CALL_RATE" in df.columns
            else pd.Series(np.nan, index=df.index)
        )
        fx_col = (
            df["USD_INR_EXCHANGE_RATE"]
            if "USD_INR_EXCHANGE_RATE" in df.columns
            else pd.Series(np.nan, index=df.index)
        )
        gsec = pd.to_numeric(gsec_col, errors="coerce")
        call = pd.to_numeric(call_col, errors="coerce")
        df["risk_free_rate"] = (gsec.fillna(call).fillna(6.5) / 100.0).clip(0.02, 0.15)
        usdinr = pd.to_numeric(fx_col, errors="coerce").ffill()
        df["usdinr_ret_20d"] = usdinr.pct_change(20).fillna(0.0)
    else:
        df["risk_free_rate"] = 0.065
        df["usdinr_ret_20d"] = 0.0

    # Market breadth & delivery flow (exact date merge, no forward fill across future)
    if breadth_df is not None and not breadth_df.empty:
        b = breadth_df.sort_values("trade_date").copy()
        b["trade_date"] = pd.to_datetime(b["trade_date"])
        b = b.groupby("trade_date", as_index=False)[["breadth_adv_pct", "median_deliv_pct"]].mean()
        if b["trade_date"].duplicated().any():
            raise ValueError("breadth_df must contain at most one row per trade_date")
        df = df.merge(
            b[["trade_date", "breadth_adv_pct", "median_deliv_pct"]], on="trade_date", how="left"
        )
    else:
        df["breadth_adv_pct"] = np.nan
        df["median_deliv_pct"] = np.nan

    # Forward targets (strictly for training/evaluation, never used as features)
    fwd_log_rets = pd.concat(
        [log_ret.shift(-k) for k in range(1, horizon_days + 1)],
        axis=1,
    )
    valid_fwd = fwd_log_rets.notna().all(axis=1)
    df["fwd_rv"] = np.where(
        valid_fwd,
        np.sqrt((fwd_log_rets**2).mean(axis=1)) * ann,
        np.nan,
    )
    df["fwd_ret"] = df["spot"].shift(-horizon_days) / df["spot"] - 1.0
    df["fwd_vrp"] = df["iv_proxy"] - df["fwd_rv"]
    df["symbol"] = symbol.upper()
    df["trade_date"] = df["trade_date"].dt.date
    return df


def load_options_market_panel(
    *,
    symbol: str = "NIFTY",
    data_dir: Path = Path("data/lake"),
    start: date | None = None,
    end: date | None = None,
    horizon_days: int = 5,
    include_breadth: bool = True,
) -> pd.DataFrame:
    """Load real lake data and build the options market panel for ``symbol``."""
    sym = symbol.upper()
    if sym not in UNDERLYING_SPECS:
        raise ValueError(
            f"Unsupported underlying '{symbol}'. Choose from {sorted(UNDERLYING_SPECS)}"
        )

    spec = UNDERLYING_SPECS[sym]
    peer_name = "Nifty Bank" if sym == "NIFTY" else "Nifty 50"
    idx_raw = _read_index_series(data_dir, {spec.index_name, "India VIX", peer_name})

    def _slice(name: str) -> pd.DataFrame:
        sub = idx_raw[idx_raw["index_key"] == name.lower()].copy()
        return sub.rename(
            columns={
                "Open Index Value": "open",
                "High Index Value": "high",
                "Low Index Value": "low",
                "Closing Index Value": "close",
            }
        )[["trade_date", "open", "high", "low", "close"]]

    spot_df = _slice(spec.index_name)
    vix_df = _slice("India VIX")
    peer_df = _slice(peer_name)
    macro_df = _read_macro_pivot(data_dir)
    breadth_df = _read_delivery_breadth(data_dir) if include_breadth else None

    panel = build_options_panel_from_frames(
        spot_df=spot_df,
        vix_df=vix_df,
        peer_df=peer_df,
        macro_df=macro_df,
        breadth_df=breadth_df,
        symbol=sym,
        horizon_days=horizon_days,
    )
    if start is not None:
        panel = panel[panel["trade_date"] >= start]
    if end is not None:
        panel = panel[panel["trade_date"] <= end]
    return panel.reset_index(drop=True)
