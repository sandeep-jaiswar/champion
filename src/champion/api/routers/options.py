"""Read-only options analytics and strategic calls API router."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pandas as pd
from fastapi import APIRouter, HTTPException, Query

from champion.options.data import UNDERLYING_SPECS
from champion.options.pricing import STRATEGY_SPECS

router = APIRouter(prefix="/options", tags=["Options Analytics"])


@router.get("/strategies")
async def list_option_strategies() -> dict[str, Any]:
    """List supported multi-leg options payoff structures."""
    return {
        "underlyings": list(UNDERLYING_SPECS.keys()),
        "strategies": [
            {
                "name": spec.name,
                "direction": spec.direction,
                "vol_bias": spec.vol_bias,
                "description": spec.description,
                "legs": [
                    {"option_type": t, "target_delta": d, "qty_sign": q}
                    for t, d, q in spec.legs
                ],
            }
            for spec in STRATEGY_SPECS.values()
        ],
    }


@router.get("/analysis")
async def get_options_analysis(
    symbol: str = Query("NIFTY", description="Underlying symbol: NIFTY or BANKNIFTY"),
    models_dir: str = Query("data/models", include_in_schema=False),
) -> dict[str, Any]:
    """Return latest strategic options call, OOS strategy comparison, and walk-forward curve."""
    sym = symbol.strip().upper()
    if sym not in UNDERLYING_SPECS:
        raise HTTPException(
            status_code=422,
            detail=f"Unsupported symbol '{symbol}'. Choose from {sorted(UNDERLYING_SPECS)}",
        )

    allowed_root = Path("data/models").resolve()
    requested_base = Path(models_dir).resolve()
    try:
        requested_base.relative_to(allowed_root)
    except ValueError as exc:
        raise HTTPException(
            status_code=422,
            detail="Invalid models_dir; path must be within data/models.",
        ) from exc

    base = requested_base
    meta_path = base / f"options_{sym.lower()}_metadata.json"
    eq_path = base / f"options_{sym.lower()}_backtest_equity.csv"

    if not meta_path.exists():
        raise HTTPException(
            status_code=404,
            detail=(
                f"Options artifacts for {sym} not found. "
                f"Run `champion options train --symbol {sym}` to generate them."
            ),
        )

    metadata = json.loads(meta_path.read_text(encoding="utf-8"))
    equity_curve: list[dict[str, Any]] = []
    if eq_path.exists():
        eq_df = pd.read_csv(eq_path)
        equity_curve = [
            {str(k): v for k, v in row.items()}
            for row in eq_df.tail(500).to_dict(orient="records")
        ]

    return {
        "symbol": sym,
        "metadata": metadata,
        "equity_curve": equity_curve,
    }
