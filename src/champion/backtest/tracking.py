"""MLflow tracking for factor backtests.

One run per backtest. Everything needed to reproduce and to audit the result is
recorded: configuration, cost assumptions, factor weights, data cut-off, the
factor/adjustment code version, the git commit, the picks for every rebalance
and every simulated trade.
"""

from __future__ import annotations

import json
import math
import os
import subprocess
import tempfile
import urllib.request
from dataclasses import asdict
from pathlib import Path
from typing import Any

import bt
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import mlflow  # noqa: E402

from champion.backtest.costs import IndiaDeliveryCosts  # noqa: E402
from champion.backtest.engine import BacktestResult  # noqa: E402
from champion.research.factors import BLEND_WEIGHTS  # noqa: E402

EXPERIMENT = "champion-factor-backtests"
LOCAL_SERVER = "http://127.0.0.1:5000"
DISCLAIMER = (
    "Research output, not investment advice. Past performance does not predict future results."
)


def resolve_tracking_uri(explicit: str | None = None) -> str:
    """Explicit URI, else the local MLflow server if it is up, else the file store.

    The CLI defaults ``MLFLOW_TRACKING_URI`` to a file store at import time, so the
    environment alone cannot tell us whether the user's MLflow server is running.
    """
    if explicit:
        return explicit
    try:
        with urllib.request.urlopen(f"{LOCAL_SERVER}/health", timeout=2) as response:  # noqa: S310
            if response.status == 200:
                return LOCAL_SERVER
    except OSError:
        pass
    return os.environ.get("MLFLOW_TRACKING_URI", "file:./mlruns")


def _git(*args: str) -> str | None:
    try:
        out = subprocess.run(["git", *args], capture_output=True, text=True, timeout=10, check=True)  # noqa: S603, S607
        return out.stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return None


def _finite(value: Any) -> bool:
    return isinstance(value, int | float) and math.isfinite(value)


def log_backtest(
    result: BacktestResult,
    *,
    costs: IndiaDeliveryCosts,
    data_through: str,
    code_version: str,
    adjustments_applied: int,
    adjustments_rejected: int,
    tracking_uri: str | None = None,
    run_name: str | None = None,
) -> tuple[str, str]:
    """Record a backtest in MLflow. Returns (run_id, tracking_uri used)."""
    uri = resolve_tracking_uri(tracking_uri)
    if uri.startswith("file:"):
        os.environ.setdefault("MLFLOW_ALLOW_FILE_STORE", "true")
    mlflow.set_tracking_uri(uri)
    mlflow.set_experiment(EXPERIMENT)
    cfg = result.config
    name = run_name or f"{cfg.style}-top{cfg.top_n}-{cfg.start}-{cfg.end}"
    with mlflow.start_run(run_name=name) as run:
        params = {k: str(v) for k, v in result.config_dict().items()}
        params.update({f"cost_{k}": v for k, v in asdict(costs).items()})
        params.update({f"weight_{k}": v for k, v in BLEND_WEIGHTS.items()})
        params["engine"] = f"bt {bt.__version__}"
        params["price_basis"] = "split/bonus adjusted, price return (no dividends)"
        mlflow.log_params(params)
        mlflow.log_metrics({k: float(v) for k, v in result.stats.items() if _finite(v)})
        for step, (_, row) in enumerate(result.equity.resample("ME").last().iterrows()):
            mlflow.log_metrics(
                {
                    "equity_strategy": float(row["strategy"]),
                    "equity_benchmark": float(row["benchmark"]),
                },
                step=step,
            )
        for year, row in result.yearly.iterrows():
            mlflow.log_metrics(
                {
                    f"year_{year}_strategy": float(row["strategy"]),
                    f"year_{year}_benchmark": float(row["benchmark"]),
                }
            )
        sha = _git("rev-parse", "--short", "HEAD")
        dirty = bool(_git("status", "--porcelain"))
        mlflow.set_tags(
            {
                "data_through": data_through,
                "factor_code_version": code_version,
                "git_commit": sha or "unknown",
                "uncommitted_changes": str(dirty),
                "price_adjustments_applied": str(adjustments_applied),
                "price_adjustments_rejected": str(adjustments_rejected),
                "disclaimer": DISCLAIMER,
                "note": " | ".join(result.notes),
            }
        )
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            result.equity.to_csv(out / "equity_curve.csv")
            result.yearly.to_csv(out / "yearly_returns.csv")
            result.picks.write_csv(out / "picks_by_rebalance.csv")
            result.transactions.to_csv(out / "transactions.csv")
            (out / "summary.json").write_text(
                json.dumps(
                    {"config": result.config_dict(), "stats": result.stats, "notes": result.notes},
                    indent=2,
                    default=str,
                ),
                encoding="utf-8",
            )
            for file in out.iterdir():
                mlflow.log_artifact(str(file))
        fig, ax = plt.subplots(figsize=(9, 4.5))
        result.equity["strategy"].plot(ax=ax, label="strategy (net of costs)")
        result.equity["strategy_gross"].plot(ax=ax, label="strategy (gross)", alpha=0.6)
        result.equity["benchmark"].plot(ax=ax, label="equal-weight eligible universe", alpha=0.8)
        ax.set_title(f"{name}  (rebased to 100)")
        ax.legend()
        ax.grid(alpha=0.3)
        mlflow.log_figure(fig, "equity_curve.png")
        plt.close(fig)
        return run.info.run_id, uri
