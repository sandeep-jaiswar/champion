import json
from datetime import date

import mlflow
import pytest
from champion.backtest.costs import IndiaDeliveryCosts
from champion.backtest.engine import StrategyConfig, run_backtest
from champion.backtest.tracking import EXPERIMENT, log_backtest, resolve_tracking_uri

from tests.unit.test_backtest_engine import CFG, _world


def test_explicit_uri_always_wins_and_unreachable_server_falls_back(monkeypatch) -> None:
    assert resolve_tracking_uri("file:./x") == "file:./x"
    monkeypatch.setattr("champion.backtest.tracking.LOCAL_SERVER", "http://127.0.0.1:1")
    monkeypatch.setenv("MLFLOW_TRACKING_URI", "file:./fallback")
    assert resolve_tracking_uri() == "file:./fallback"


def test_run_records_params_metrics_tags_and_artifacts(tmp_path) -> None:
    history, prices = _world(informative=True)
    result = run_backtest(history, prices, CFG)
    uri = (tmp_path / "mlruns").as_uri()
    run_id, used = log_backtest(
        result,
        costs=IndiaDeliveryCosts(),
        data_through="2025-12-31",
        code_version="abc123",
        adjustments_applied=3,
        adjustments_rejected=1,
        tracking_uri=uri,
    )
    assert used == uri
    client = mlflow.tracking.MlflowClient(uri)
    run = client.get_run(run_id)
    assert client.get_experiment_by_name(EXPERIMENT) is not None
    assert run.data.params["style"] == "blend" and run.data.params["top_n"] == "5"
    assert (
        run.data.params["cost_stt_rate"] == "0.001" and run.data.params["weight_quality"] == "0.4"
    )
    assert run.data.metrics["cagr"] == pytest.approx(result.stats["cagr"])
    assert run.data.metrics["benchmark_cagr"] == pytest.approx(result.stats["benchmark_cagr"])
    assert (
        run.data.tags["data_through"] == "2025-12-31"
        and run.data.tags["factor_code_version"] == "abc123"
    )
    assert "not investment advice" in run.data.tags["disclaimer"]
    assert len(client.get_metric_history(run_id, "equity_strategy")) >= 12
    artifacts = {a.path for a in client.list_artifacts(run_id)}
    assert {
        "equity_curve.csv",
        "picks_by_rebalance.csv",
        "transactions.csv",
        "summary.json",
        "equity_curve.png",
    } <= artifacts
    summary = json.loads(
        open(client.download_artifacts(run_id, "summary.json"), encoding="utf-8").read()
    )
    assert summary["config"]["start"] == str(date(2024, 6, 1)) and "stats" in summary


def test_config_is_unchanged_by_logging(tmp_path) -> None:
    history, prices = _world(informative=True)
    result = run_backtest(history, prices, CFG)
    before = result.config_dict()
    log_backtest(
        result,
        costs=IndiaDeliveryCosts(),
        data_through="x",
        code_version="y",
        adjustments_applied=0,
        adjustments_rejected=0,
        tracking_uri=(tmp_path / "m").as_uri(),
    )
    assert result.config_dict() == before and isinstance(CFG, StrategyConfig)
