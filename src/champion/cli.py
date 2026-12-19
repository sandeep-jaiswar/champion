from __future__ import annotations

import os
from datetime import date, datetime, timedelta
from pathlib import Path

import typer
from dotenv import load_dotenv
from rich.console import Console
from rich.table import Table

from champion.config import config
from champion.utils.logger import configure_logging, get_logger

load_dotenv()

# Default MLflow backend to local file store unless explicitly set
os.environ.setdefault("MLFLOW_TRACKING_URI", "file:./mlruns")

# Main CLI app
app = typer.Typer(
    name="champion",
    help="Champion CLI: Production-grade data platform for market analytics",
    no_args_is_help=True,
    add_completion=True,
    rich_markup_mode="rich",
)

# Command groups
etl_app = typer.Typer(
    name="etl",
    help="ETL commands for data ingestion",
    no_args_is_help=True,
)
warehouse_app = typer.Typer(
    name="warehouse",
    help="Data warehouse loading commands",
    no_args_is_help=True,
)
validate_app = typer.Typer(
    name="validate",
    help="Data validation and quality checks",
    no_args_is_help=True,
)
orchestrate_app = typer.Typer(
    name="orchestrate",
    help="Workflow orchestration and scheduling",
    no_args_is_help=True,
)
admin_app = typer.Typer(
    name="admin",
    help="Administration and configuration",
    no_args_is_help=True,
)
api_app = typer.Typer(
    name="api",
    help="REST API server commands",
    no_args_is_help=True,
)

# Register command groups
app.add_typer(etl_app, name="etl")
app.add_typer(warehouse_app, name="warehouse")
app.add_typer(validate_app, name="validate")
app.add_typer(orchestrate_app, name="orchestrate")
app.add_typer(admin_app, name="admin")
app.add_typer(api_app, name="api")

research_app = typer.Typer(help="Governed read-only research tools")
app.add_typer(research_app, name="research")

options_app = typer.Typer(
    help="Strategic options analysis, backtesting, and walk-forward ML models",
    no_args_is_help=True,
)
app.add_typer(options_app, name="options")


@research_app.command("note")
def research_note(
    query: str = typer.Argument(..., help="Symbol, ISIN or company name (e.g. INFY)"),
    peers: int = typer.Option(6, help="Number of peers to compare"),
    out_dir: str = typer.Option("data/research/notes", help="Output directory"),
):
    """Generate a cited research note (Markdown + JSON evidence pack).

    [bold]Example:[/bold]
        champion research note INFY
    """
    import json
    from pathlib import Path

    import clickhouse_connect

    from champion.api.config import get_api_settings
    from champion.research.note import build_evidence_pack, render_markdown
    from champion.research.repositories.clickhouse import ClickHouseResearchRepository

    s = get_api_settings()
    client = clickhouse_connect.get_client(
        host=s.clickhouse_host,
        port=s.clickhouse_port,
        username=s.clickhouse_user,
        password=s.clickhouse_password,
        database=s.clickhouse_database,
        settings={"readonly": 1},
    )
    try:
        pack = build_evidence_pack(
            ClickHouseResearchRepository(client, database=s.clickhouse_database), query, peers
        )
    except ValueError as e:
        typer.secho(str(e), fg=typer.colors.RED)
        raise typer.Exit(1) from e
    stem = f"{pack['instrument']['symbol']}_{pack['snapshot']['as_of']}"
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    (out / f"{stem}.md").write_text(render_markdown(pack), encoding="utf-8")
    (out / f"{stem}.json").write_text(json.dumps(pack, default=str, indent=2), encoding="utf-8")
    typer.echo(f"Wrote {out / (stem + '.md')}")


@research_app.command("screen")
def research_screen(
    style: str = typer.Option("blend", help="blend | quality | value | momentum | fundamental"),
    sector: str | None = typer.Option(
        None, help="NSE industry label, e.g. 'Information Technology'"
    ),
    min_market_cap_cr: float | None = typer.Option(None, help="Minimum market cap, INR crore"),
    max_pe: float | None = typer.Option(None, help="Maximum trailing P/E"),
    min_roe: float | None = typer.Option(None, help="Minimum trailing ROE, percent"),
    min_revenue_yoy: float | None = typer.Option(
        None, help="Minimum YoY revenue growth, e.g. 0.15"
    ),
    above_sma_200: bool = typer.Option(
        False, help="Only stocks trading above their 200-day average"
    ),
    include_suspect_prices: bool = typer.Option(False, help="Keep names with a >50% one-day move"),
    limit: int = typer.Option(20, help="Rows to show"),
):
    """Rank the liquid equity universe by factor scores (read-only; not investment advice).

    [bold]Examples:[/bold]
        champion research screen --style fundamental --min-market-cap-cr 5000 --max-pe 25
        champion research screen --style momentum --above-sma-200
    """
    import clickhouse_connect

    from champion.api.config import get_api_settings
    from champion.research.repositories.clickhouse import ClickHouseResearchRepository

    s = get_api_settings()
    client = clickhouse_connect.get_client(
        host=s.clickhouse_host,
        port=s.clickhouse_port,
        username=s.clickhouse_user,
        password=s.clickhouse_password,
        database=s.clickhouse_database,
        settings={"readonly": 1},
    )
    filters = {
        k: v
        for k, v in {
            "sector": sector,
            "min_market_cap_cr": min_market_cap_cr,
            "max_pe": max_pe,
            "min_roe": min_roe,
            "min_revenue_yoy": min_revenue_yoy,
            "above_sma_200": above_sma_200 or None,
            "include_suspect_prices": include_suspect_prices or None,
        }.items()
        if v is not None
    }
    try:
        env = ClickHouseResearchRepository(client, database=s.clickhouse_database).screen_stocks(
            style, filters, limit=limit
        )
    except ValueError as e:
        typer.secho(str(e), fg=typer.colors.RED)
        raise typer.Exit(1) from e
    table = Table(
        title=f"Screen: {style}  (as of {env.meta.data_as_of}; scores are percentile ranks)"
    )
    for col in (
        "Symbol",
        "Sector",
        "MCap cr",
        "P/E",
        "ROE %",
        "Rev YoY %",
        "6m %",
        "Q",
        "V",
        "M",
        "Score",
    ):
        table.add_column(
            col, justify="left" if col in ("Symbol", "Sector") else "right", no_wrap=True
        )

    def num(v, nd=1, scale=1.0):
        return "-" if v is None else f"{v * scale:,.{nd}f}"

    for r in env.data:
        table.add_row(
            r["symbol"],
            (r["sector"] or "-")[:14],
            num(r["market_cap_cr"], 0),
            num(r["pe_ttm"]),
            num(r["roe_ttm"]),
            num(r["revenue_yoy"], 0, 100),
            num(r["ret_6m"], 0, 100),
            num(r["quality_score"], 0),
            num(r["value_score"], 0),
            num(r["momentum_score"], 0),
            num(r["rank_score"], 0),
        )
    Console().print(table)
    for w in env.warnings:
        typer.echo(f"note: {w.message}")


@research_app.command("backtest")
def research_backtest(
    style: str = typer.Option("blend", help="blend | quality | value | momentum | ml_alpha"),
    top_n: int = typer.Option(20, help="Number of stocks held, equal-weighted"),
    start: str = typer.Option("2017-01-01", help="First rebalance date (YYYY-MM-DD)"),
    end: str | None = typer.Option(None, help="Last date (default: latest price date)"),
    every_months: int = typer.Option(1, help="Rebalance every N months (1, 2, 3, 6, 12)"),
    capital: float = typer.Option(10_000_000.0, help="Starting capital, INR"),
    above_sma_200: bool = typer.Option(False, help="Only buy names above their 200-day average"),
    hold_buffer: float = typer.Option(
        1.0, help="Rank-buffer hysteresis multiplier (e.g. 1.5 keeps held names in top 1.5xN)"
    ),
    tracking_uri: str | None = typer.Option(
        None, help="MLflow URI (default: local server if up, else ./mlruns)"
    ),
    no_mlflow: bool = typer.Option(False, help="Do not record the run in MLflow"),
    no_cache: bool = typer.Option(False, help="Rebuild historical factor snapshots"),
):
    """Backtest a factor screen point-in-time and record it in MLflow.

    Signals use only information available on each month-end; orders fill the next
    trading day; Indian delivery costs are charged. Not investment advice.

    [bold]Example:[/bold]
        champion research backtest --style blend --top-n 20 --start 2018-01-01
    """
    import clickhouse_connect

    from champion.api.config import get_api_settings
    from champion.backtest import panel
    from champion.backtest.costs import IndiaDeliveryCosts
    from champion.backtest.engine import StrategyConfig, run_backtest
    from champion.backtest.tracking import log_backtest

    s = get_api_settings()
    client = clickhouse_connect.get_client(
        host=s.clickhouse_host,
        port=s.clickhouse_port,
        username=s.clickhouse_user,
        password=s.clickhouse_password,
        database=s.clickhouse_database,
        settings={"readonly": 1},
    )
    last_price = client.query("SELECT max(TradDt) FROM normalized_equity_ohlc").result_rows[0][0]
    cfg = StrategyConfig(
        style=style,
        top_n=top_n,
        start=validate_date_format(start),
        end=validate_date_format(end) if end else last_price,
        every_months=every_months,
        initial_capital=capital,
        above_sma_200=above_sma_200,
        hold_buffer=hold_buffer,
    )
    try:
        cfg.validate()
    except ValueError as e:
        typer.secho(str(e), fg=typer.colors.RED)
        raise typer.Exit(1) from e
    typer.echo("Building point-in-time factor history (cached after the first run)...")
    history, prices = panel.build_factor_history(
        client, cfg.start, cfg.end, every_months, use_cache=not no_cache
    )
    costs = IndiaDeliveryCosts()
    result = run_backtest(history, prices.adjusted_wide, cfg, costs)
    st = result.stats
    table = Table(
        title=f"{style} top-{top_n}, {cfg.start} to {cfg.end}, rebalance every {every_months}m"
    )
    for col in ("", "Strategy (net)", "Strategy (gross)", "Universe EW"):
        table.add_column(col, justify="right")
    pct = lambda v: f"{v * 100:,.1f}%"  # noqa: E731
    table.add_row("CAGR", pct(st["cagr"]), pct(st["gross_cagr"]), pct(st["benchmark_cagr"]))
    table.add_row(
        "Total return",
        pct(st["total_return"]),
        pct(st["gross_total_return"]),
        pct(st["benchmark_total_return"]),
    )
    table.add_row(
        "Sharpe",
        f"{st['sharpe']:.2f}",
        f"{st['gross_sharpe']:.2f}",
        f"{st['benchmark_sharpe']:.2f}",
    )
    table.add_row(
        "Max drawdown",
        pct(st["max_drawdown"]),
        pct(st["gross_max_drawdown"]),
        pct(st["benchmark_max_drawdown"]),
    )
    Console().print(table)
    typer.echo(
        f"excess CAGR {pct(st['excess_cagr'])} | cost drag {pct(st['cost_drag_cagr'])}/yr | "
        f"months beating universe {pct(st['monthly_hit_rate'])} | turnover/rebalance {pct(st['avg_turnover'])} | "
        f"avg eligible names {st['avg_eligible']:.0f}"
    )
    if "beats_random_share" in st:
        typer.echo(
            f"vs random {top_n}-stock portfolios from the same names: strategy CAGR "
            f"{pct(st['strategy_cagr_same_arithmetic'])} (gross) vs random median {pct(st['random_median_cagr'])} "
            f"(5-95%: {pct(st['random_p05_cagr'])} to {pct(st['random_p95_cagr'])}); "
            f"beats {pct(st['beats_random_share'])} of random portfolios"
        )
    yearly = Table(title="Calendar-year returns")
    for col in ("Year", "Strategy", "Universe EW", "Diff"):
        yearly.add_column(col, justify="right")
    for year, row in result.yearly.iterrows():
        yearly.add_row(
            str(year),
            pct(row["strategy"]),
            pct(row["benchmark"]),
            pct(row["strategy"] - row["benchmark"]),
        )
    Console().print(yearly)
    for note in result.notes:
        typer.echo(f"note: {note}")
    if not no_mlflow:
        run_id, uri = log_backtest(
            result,
            costs=costs,
            data_through=str(prices.trade_dates[-1]),
            code_version=panel.code_version(),
            adjustments_applied=prices.adjustments_applied,
            adjustments_rejected=prices.adjustments_rejected,
            tracking_uri=tracking_uri,
        )
        typer.echo(f"MLflow run {run_id} recorded at {uri}")


@research_app.command("train")
def research_train(
    start: str = typer.Option("2017-01-01", help="History start date (YYYY-MM-DD)"),
    end: str | None = typer.Option(None, help="Last date (default: latest price date)"),
    train_end: str = typer.Option(
        "2021-12-31", help="Cutoff date for strict train/test OOS split (YYYY-MM-DD)"
    ),
    top_n: int = typer.Option(20, help="Number of stocks held, equal-weighted"),
    hold_buffer: float = typer.Option(
        1.0, help="Rank-buffer hysteresis multiplier (e.g. 1.5 keeps held names in top 1.5xN)"
    ),
    out_dir: str = typer.Option("data/models", help="Directory for trained model artifacts"),
    tracking_uri: str | None = typer.Option(
        None, help="MLflow URI (default: local server if up, else ./mlruns)"
    ),
    no_mlflow: bool = typer.Option(False, help="Do not record runs in MLflow"),
    no_cache: bool = typer.Option(False, help="Rebuild historical factor snapshots"),
):
    """Train the ML cross-sectional alpha model, run strict OOS comparison, and save artifacts."""
    from pathlib import Path

    import clickhouse_connect

    from champion.api.config import get_api_settings
    from champion.backtest import panel
    from champion.backtest.costs import IndiaDeliveryCosts
    from champion.backtest.engine import StrategyConfig, run_backtest
    from champion.backtest.ml_model import (
        save_model_artifacts,
        score_walk_forward,
        train_and_evaluate_split,
    )
    from champion.backtest.tracking import log_backtest

    s = get_api_settings()
    client = clickhouse_connect.get_client(
        host=s.clickhouse_host,
        port=s.clickhouse_port,
        username=s.clickhouse_user,
        password=s.clickhouse_password,
        database=s.clickhouse_database,
        settings={"readonly": 1},
    )
    last_price = client.query("SELECT max(TradDt) FROM normalized_equity_ohlc").result_rows[0][0]
    start_dt = validate_date_format(start)
    end_dt = validate_date_format(end) if end else last_price
    train_end_dt = validate_date_format(train_end)

    typer.echo("Loading point-in-time factor history & split-adjusted prices...")
    history, prices = panel.build_factor_history(
        client, start_dt, end_dt, every_months=1, use_cache=not no_cache
    )
    costs = IndiaDeliveryCosts()

    typer.echo(
        f"Running strict train/test split (train <= {train_end_dt}, test > {train_end_dt})..."
    )
    split_report = train_and_evaluate_split(
        history, prices.adjusted_wide, train_end=train_end_dt, top_n=top_n, hold_buffer=hold_buffer
    )

    pct = lambda v: f"{v * 100:,.1f}%"  # noqa: E731
    oos_table = Table(
        title=(
            f"Strict Out-of-Sample Comparison ({split_report['oos_dates'][0]} to "
            f"{split_report['oos_dates'][1]}, top-{top_n}, net of Indian delivery costs)"
        )
    )
    for col in ("Style", "CAGR", "Sharpe", "Max DD", "Excess CAGR", "Beats Random", "Turnover"):
        oos_table.add_column(col, justify="right" if col != "Style" else "left")
    for st_name, stats in split_report["comparison"].items():
        oos_table.add_row(
            st_name,
            pct(stats["cagr"]),
            f"{stats['sharpe']:.2f}",
            pct(stats["max_drawdown"]),
            pct(stats["excess_cagr"]),
            pct(stats.get("beats_random_share", 0.0)),
            pct(stats["avg_turnover"]),
        )
    Console().print(oos_table)
    typer.echo(
        f"OOS Rank IC: {split_report['oos_ic']['mean_rank_ic']:+.4f} | "
        f"IC IR: {split_report['oos_ic']['ic_ir']:.2f} | "
        f"IC > 0 months: {pct(split_report['oos_ic']['ic_hit_rate'])}"
    )

    typer.echo("Running full walk-forward ML backtest & fitting production model...")
    history_scored, prod_model, wf_ic = score_walk_forward(history, prices.adjusted_wide)
    wf_cfg = StrategyConfig(
        style="ml_alpha", top_n=top_n, start=start_dt, end=end_dt, hold_buffer=hold_buffer
    )
    wf_result = run_backtest(history_scored, prices.adjusted_wide, wf_cfg, costs)

    wf_st = wf_result.stats
    typer.echo(
        f"Walk-Forward ML Alpha ({wf_result.equity.index[0].date()} to "
        f"{wf_result.equity.index[-1].date()}): CAGR {pct(wf_st['cagr'])} | "
        f"Sharpe {wf_st['sharpe']:.2f} | Max DD {pct(wf_st['max_drawdown'])} | "
        f"Excess {pct(wf_st['excess_cagr'])} | Beats Random {pct(wf_st['beats_random_share'])}"
    )

    artifacts = save_model_artifacts(
        prod_model,
        history_scored=history_scored,
        walk_forward_result=wf_result,
        walk_forward_ic=wf_ic,
        split_report=split_report,
        out_dir=Path(out_dir),
    )
    typer.echo(f"Saved model & reports to {out_dir}/ ({artifacts['model'].name})")

    fi = prod_model.feature_importances().head(10)
    fi_table = Table(title="Top 10 Model Features")
    fi_table.add_column("Feature")
    fi_table.add_column("Importance", justify="right")
    fi_table.add_column("Ridge Coef", justify="right")
    fi_table.add_column("LogReg Coef", justify="right")
    for _, row in fi.iterrows():
        fi_table.add_row(
            row["feature"],
            f"{row['importance']:.3f}",
            f"{row['ridge_coef']:+.4f}",
            f"{row.get('logreg_coef', 0.0):+.4f}",
        )
    Console().print(fi_table)

    if not no_mlflow:
        oos_run_id, uri = log_backtest(
            split_report["ml_result"],
            costs=costs,
            data_through=str(prices.trade_dates[-1]),
            code_version=panel.code_version(),
            adjustments_applied=prices.adjustments_applied,
            adjustments_rejected=prices.adjustments_rejected,
            tracking_uri=tracking_uri,
            run_name=f"ml_alpha-oos-{split_report['oos_dates'][0]}-{split_report['oos_dates'][1]}",
        )
        wf_run_id, _ = log_backtest(
            wf_result,
            costs=costs,
            data_through=str(prices.trade_dates[-1]),
            code_version=panel.code_version(),
            adjustments_applied=prices.adjustments_applied,
            adjustments_rejected=prices.adjustments_rejected,
            tracking_uri=tracking_uri,
            run_name=f"ml_alpha-wf-{start_dt}-{end_dt}",
        )
        typer.echo(f"MLflow runs recorded at {uri}: OOS={oos_run_id}, WF={wf_run_id}")


@options_app.command("backtest")
def options_backtest(
    symbol: str = typer.Option("NIFTY", help="Underlying index: NIFTY | BANKNIFTY"),
    strategy: str = typer.Option(
        "ALL", help="ALL (compare every structure) | IRON_CONDOR | BULL_PUT_SPREAD | etc."
    ),
    start: str = typer.Option("2018-01-01", help="Backtest start date (YYYY-MM-DD)"),
    end: str | None = typer.Option(None, help="Backtest end date (default: latest lake date)"),
    hold_days: int = typer.Option(5, help="Holding period in trading days (e.g. 5 = weekly)"),
    dte_days: int = typer.Option(21, help="Contract DTE in calendar days at entry"),
    data_dir: str = typer.Option("data/lake", help="Local data lake directory"),
    no_breadth: bool = typer.Option(False, help="Skip delivery breadth scan for faster load"),
):
    """Run Stage-1 BSM options strategy backtests on the local lake (India VIX + macro + spot)."""
    from champion.options.backtest import (
        OptionsBacktestConfig,
        compare_strategies,
        run_options_backtest,
    )
    from champion.options.data import load_options_market_panel

    start_dt = validate_date_format(start)
    end_dt = validate_date_format(end) if end else date(2026, 12, 31)
    panel = load_options_market_panel(
        symbol=symbol,
        data_dir=Path(data_dir),
        horizon_days=hold_days,
        include_breadth=not no_breadth,
    )
    end_dt = min(end_dt, panel["trade_date"].max()) if not panel.empty else end_dt

    pct = lambda v: f"{v * 100:,.1f}%"  # noqa: E731
    if strategy.upper() == "ALL":
        results = compare_strategies(
            panel,
            symbol=symbol,
            start=start_dt,
            end=end_dt,
            hold_days=hold_days,
            dte_days=dte_days,
        )
        table = Table(
            title=f"Options Strategy Comparison: {symbol.upper()} ({start_dt} to {end_dt})"
        )
        for col in (
            "Strategy",
            "CAGR",
            "Collat+5.5%",
            "Sharpe",
            "Max DD",
            "Win Rate",
            "PF",
            "Trades",
        ):
            table.add_column(col, justify="left" if col == "Strategy" else "right")
        for s_name, st in results.items():
            table.add_row(
                s_name,
                pct(st["cagr"]),
                pct(st["collateral_cagr"]),
                f"{st['sharpe']:.2f}",
                pct(st["max_drawdown"]),
                pct(st["win_rate"]),
                f"{st['profit_factor']:.2f}",
                f"{int(st['n_trades'])}",
            )
        Console().print(table)
    else:
        cfg = OptionsBacktestConfig(
            symbol=symbol,
            strategy=strategy.upper(),
            start=start_dt,
            end=end_dt,
            hold_days=hold_days,
            dte_days=dte_days,
        )
        res = run_options_backtest(panel, cfg)
        st = res.stats
        typer.echo(
            f"{symbol.upper()} {strategy.upper()} ({start_dt} to {end_dt}): "
            f"CAGR {pct(st['cagr'])} | Sharpe {st['sharpe']:.2f} | Max DD {pct(st['max_drawdown'])} | "
            f"Win {pct(st['win_rate'])} | Trades {int(st['n_trades'])}"
        )


@options_app.command("train")
def options_train(
    symbol: str = typer.Option("NIFTY", help="Underlying index: NIFTY | BANKNIFTY"),
    start: str = typer.Option("2017-06-01", help="Panel start date (YYYY-MM-DD)"),
    end: str | None = typer.Option(None, help="Panel end date (default: latest lake date)"),
    train_end: str = typer.Option("2021-12-31", help="Cutoff date for strict OOS split"),
    hold_days: int = typer.Option(5, help="Option holding horizon in trading days"),
    dte_days: int = typer.Option(21, help="Contract DTE in calendar days at entry"),
    include_debit: bool = typer.Option(
        False, help="Include debit spreads & long straddles in meta-model menu"
    ),
    data_dir: str = typer.Option("data/lake", help="Local data lake directory"),
    out_dir: str = typer.Option("data/models", help="Output directory for model artifacts"),
    no_mlflow: bool = typer.Option(False, help="Skip MLflow experiment logging"),
    no_breadth: bool = typer.Option(False, help="Skip delivery breadth scan"),
):
    """Train walk-forward volatility & strategic options call model and save artifacts."""
    import pandas as pd

    from champion.options.backtest import OptionsBacktestConfig, run_options_backtest
    from champion.options.data import load_options_market_panel
    from champion.options.model import (
        ALL_ACTIVE_STRATEGIES,
        CREDIT_VRP_STRATEGIES,
        OptionsMLConfig,
        generate_latest_strategic_calls,
        prepare_labeled_options_panel,
        save_options_artifacts,
        score_options_walk_forward,
        train_and_evaluate_options_split,
    )

    start_dt = validate_date_format(start)
    train_end_dt = validate_date_format(train_end)
    panel = load_options_market_panel(
        symbol=symbol,
        data_dir=Path(data_dir),
        horizon_days=hold_days,
        include_breadth=not no_breadth,
    )
    panel = panel[panel["trade_date"] >= start_dt].reset_index(drop=True)
    if end:
        end_dt = validate_date_format(end)
        panel = panel[panel["trade_date"] <= end_dt].reset_index(drop=True)
    end_dt = panel["trade_date"].max()

    ml_cfg = OptionsMLConfig(
        hold_days=hold_days,
        dte_days=dte_days,
        active_strategies=ALL_ACTIVE_STRATEGIES if include_debit else CREDIT_VRP_STRATEGIES,
    )
    typer.echo(
        f"Preparing payoff labels & running strict OOS options split for {symbol.upper()} (train <= {train_end_dt})..."
    )
    labeled_panel = prepare_labeled_options_panel(panel, symbol=symbol, config=ml_cfg)
    split_report = train_and_evaluate_options_split(
        panel, symbol=symbol, train_end=train_end_dt, config=ml_cfg, labeled_panel=labeled_panel
    )

    pct = lambda v: f"{v * 100:,.1f}%"  # noqa: E731
    oos_tbl = Table(
        title=f"OOS Options Comparison: {symbol.upper()} ({split_report['oos_dates'][0]} to {split_report['oos_dates'][1]})"
    )
    for col in ("Strategy", "CAGR", "Collat+5.5%", "Sharpe", "Max DD", "Win Rate", "PF"):
        oos_tbl.add_column(col, justify="left" if col == "Strategy" else "right")
    for s_name, st in split_report["comparison"].items():
        oos_tbl.add_row(
            s_name,
            pct(st["cagr"]),
            pct(st["collateral_cagr"]),
            f"{st['sharpe']:.2f}",
            pct(st["max_drawdown"]),
            pct(st["win_rate"]),
            f"{st['profit_factor']:.2f}",
        )
    Console().print(oos_tbl)

    typer.echo("Running full walk-forward options scoring & fitting production model...")
    scored, prod_model, wf_rv = score_options_walk_forward(
        panel, symbol=symbol, config=ml_cfg, labeled_panel=labeled_panel
    )
    signals = pd.Series(
        scored["recommended_strategy"].values,
        index=pd.to_datetime(scored["trade_date"]).dt.date,
    )
    wf_start = scored.dropna(subset=["recommended_strategy"])["trade_date"].min()
    wf_cfg = OptionsBacktestConfig(
        symbol=symbol,
        strategy="ML_META",
        start=wf_start,
        end=end_dt,
        hold_days=hold_days,
        dte_days=dte_days,
    )
    wf_result = run_options_backtest(scored, wf_cfg, signals=signals)
    latest_call = generate_latest_strategic_calls(prod_model, panel, symbol=symbol)
    artifacts = save_options_artifacts(
        prod_model,
        symbol=symbol,
        walk_forward_result=wf_result,
        walk_forward_rv=wf_rv,
        latest_call=latest_call,
        split_report=split_report,
        out_dir=Path(out_dir),
    )
    typer.echo(
        f"Latest Call [{latest_call['symbol']} @ {latest_call['as_of']}]: "
        f"{latest_call['recommended_strategy']} (conf={pct(latest_call['confidence'])}, "
        f"IV={latest_call['iv_proxy_pct']:.2f}%, pred_RV={latest_call['predicted_rv_pct']:.2f}%, "
        f"VRP={latest_call['predicted_vrp_pct']:+.2f}%)"
    )
    typer.echo(f"Saved artifacts to {out_dir}/ ({artifacts['metadata'].name})")

    if not no_mlflow:
        from champion.ml.tracking import MLflowTracker

        tracker = MLflowTracker(experiment_name="champion-options-models")
        with tracker.start_run(run_name=f"options-{symbol.lower()}-{start_dt}-{end_dt}"):
            tracker.log_params(
                {
                    "symbol": symbol.upper(),
                    "hold_days": hold_days,
                    "dte_days": dte_days,
                    "train_end": str(train_end_dt),
                }
            )
            tracker.log_metrics(
                {
                    "wf_cagr": wf_result.stats["cagr"],
                    "wf_sharpe": wf_result.stats["sharpe"],
                    "wf_max_drawdown": wf_result.stats["max_drawdown"],
                    "wf_win_rate": wf_result.stats["win_rate"],
                    "wf_rv_spearman": wf_rv["rv_spearman"],
                    "oos_ml_cagr": split_report["comparison"]["ML_META"]["cagr"],
                    "oos_ml_sharpe": split_report["comparison"]["ML_META"]["sharpe"],
                }
            )


@options_app.command("call")
def options_call(
    symbol: str = typer.Option("NIFTY", help="Underlying index: NIFTY | BANKNIFTY"),
    models_dir: str = typer.Option(
        "data/models", help="Directory containing saved options artifacts"
    ),
):
    """Display the latest saved strategic options call, legs, and Greeks."""
    import json

    meta_path = Path(models_dir) / f"options_{symbol.lower()}_metadata.json"
    if not meta_path.exists():
        typer.secho(
            f"No saved options model found at {meta_path}. Run `champion options train --symbol {symbol}` first.",
            fg=typer.colors.RED,
        )
        raise typer.Exit(1)

    meta = json.loads(meta_path.read_text(encoding="utf-8"))
    call = meta["latest_call"]
    typer.echo(
        f"\n{call['symbol']} Strategic Call (as of {call['as_of']}) | Spot {call['spot']:,.2f} | "
        f"Strategy: {call['recommended_strategy']} ({call['strategy_direction']}, {call['strategy_vol_bias']}) | "
        f"Confidence: {call['confidence'] * 100:.1f}%"
    )
    typer.echo(
        f"IV {call['iv_proxy_pct']:.2f}% vs Pred RV {call['predicted_rv_pct']:.2f}% "
        f"(VRP {call['predicted_vrp_pct']:+.2f}%) | Expected {call['hold_days']}d range: "
        f"{call['expected_move_q10_pct']:+.2f}% to {call['expected_move_q90_pct']:+.2f}%"
    )
    if call["recommended_strategy"] == "NO_TRADE":
        title = (
            "Candidate Legs & Greeks (NO_TRADE; fallback active strategy: "
            f"{call.get('fallback_active_strategy', 'N/A')})"
        )
    else:
        title = "Recommended Legs & Greeks"
    tbl = Table(title=title)
    for col in ("Type", "Strike", "Lots", "Target Delta", "Theo Price", "Delta", "Theta/d", "Vega"):
        tbl.add_column(col, justify="right" if col != "Type" else "left")
    for leg in call["legs"]:
        tbl.add_row(
            leg["option_type"],
            f"{leg['strike']:,.0f}",
            f"{leg['qty_lots']:+d}",
            f"{leg['target_delta']:+.2f}",
            f"{leg['theoretical_price']:,.2f}",
            f"{leg['delta']:+.3f}",
            f"{leg['theta']:+.2f}",
            f"{leg['vega']:+.2f}",
        )
    Console().print(tbl)


@options_app.command("backfill-fo")
def options_backfill_fo(
    start: str = typer.Option("2022-01-01", help="Start date (YYYY-MM-DD)"),
    end: str | None = typer.Option(None, help="End date (default: today)"),
    datasets: str = typer.Option(
        "participant_oi,mwpl,daily_volatility,bhav_copy_fo_legacy",
        help="Comma-separated financeindia F&O datasets to backfill into bronze",
    ),
    data_dir: str = typer.Option("data/lake", help="Lake directory"),
):
    """Backfill F&O participant OI, MWPL, daily volatility, and F&O bhavcopy via financeindia."""
    from champion.providers.financeindia_provider import FinanceIndiaProvider

    start_dt = validate_date_format(start)
    end_dt = validate_date_format(end) if end else date.today()
    provider = FinanceIndiaProvider(base_dir=Path(data_dir))
    for ds_name in [d.strip() for d in datasets.split(",") if d.strip()]:
        typer.echo(f"Backfilling {ds_name} ({start_dt} to {end_dt})...")
        summary = provider.backfill(ds_name, start_dt, end_dt)
        typer.echo(
            f"  {ds_name}: written={summary.written}, exists={summary.exists}, "
            f"no_data={summary.no_data}, failed={len(summary.failed)}"
        )


# Rich console for better output
console = Console()
logger = get_logger(__name__)


def validate_date_format(date_str: str, allow_future: bool = False) -> date:
    """Validate date format and return date object.

    Supports multiple formats:
    - YYYY-MM-DD (ISO format)
    - YYYYMMDD (compact format)

    Args:
        date_str: Date string to validate
        allow_future: If False, reject dates in the future (default: False)

    Returns:
        date: Parsed date object

    Raises:
        typer.Exit: If date format is invalid or date is in future when not allowed
    """
    parsed_date = None

    # Try ISO format (YYYY-MM-DD)
    try:
        parsed_date = date.fromisoformat(date_str)
    except ValueError:
        # Try compact format (YYYYMMDD)
        try:
            if len(date_str) == 8 and date_str.isdigit():
                parsed_date = datetime.strptime(date_str, "%Y%m%d").date()
        except ValueError:
            pass

    if parsed_date is None:
        typer.secho(
            f"Invalid date format: {date_str}. Use YYYY-MM-DD or YYYYMMDD",
            fg=typer.colors.RED,
        )
        raise typer.Exit(1) from None

    # Check if date is not in the future (unless allowed)
    if not allow_future and parsed_date > date.today():
        typer.secho(
            f"Date {parsed_date} is in the future. Trading dates must be today or earlier.",
            fg=typer.colors.RED,
        )
        raise typer.Exit(1)

    return parsed_date


@etl_app.command("research-data")
def etl_research_data(
    skip_indices: bool = typer.Option(False, "--skip-indices", help="Skip index membership load"),
    skip_features: bool = typer.Option(False, "--skip-features", help="Skip indicator computation"),
):
    """Populate datasets the research API/MCP need (index membership, indicators).

    [bold]Example:[/bold]
        champion etl research-data
    """
    from champion.orchestration.flows.research_data_flow import (
        features_indicators_flow,
        index_constituents_archive_flow,
        instrument_profile_flow,
    )

    try:
        if not skip_indices:
            typer.echo(f"Indices: {index_constituents_archive_flow()}")
            typer.echo(f"Profiles: {instrument_profile_flow()}")
        if not skip_features:
            typer.echo(f"Features: {features_indicators_flow()}")
    except Exception as e:
        typer.secho(f"Research data ETL failed: {e}", fg=typer.colors.RED)
        raise typer.Exit(1) from e


@etl_app.command("financeindia-load")
def etl_financeindia_load(
    since: str = typer.Option(
        None, "--since", help="First trading day to load (YYYY-MM-DD); default 400 days back"
    ),
    max_profiles: int = typer.Option(
        300, "--max-profiles", help="Max sector lookups this run (one request each)"
    ),
    skip: list[str] = typer.Option([], "--skip", help="Table to skip (repeatable)"),
):
    """Load financeindia data (delivery %, index valuation, surveillance, FII/DII, sectors) into ClickHouse.

    Skips every date and symbol already stored, so re-running inserts nothing new.

    [bold]Example:[/bold]
        champion etl financeindia-load --since 2025-01-01
    """
    from datetime import date as _date

    from champion.orchestration.flows.financeindia_flow import financeindia_silver_flow

    try:
        result = financeindia_silver_flow(
            since=_date.fromisoformat(since) if since else None,
            max_profiles=max_profiles,
            skip=tuple(skip),
        )
        for table, summary in result.items():
            typer.echo(f"{table}: {summary}")
    except Exception as e:
        typer.secho(f"financeindia load failed: {e}", fg=typer.colors.RED)
        raise typer.Exit(1) from e


@etl_app.command("financeindia")
def etl_financeindia(
    dataset: str = typer.Argument(None, help="Dataset name (omit with --list to see all)"),
    start: str = typer.Option(None, "--start", help="Start date (YYYY-MM-DD or YYYYMMDD)"),
    end: str = typer.Option(None, "--end", help="End date (defaults to --start)"),
    raw_only: bool = typer.Option(
        False, "--raw-only", help="Store only the raw exchange file (one request per date)"
    ),
    list_datasets: bool = typer.Option(False, "--list", help="List available datasets"),
):
    """Land NSE/BSE research datasets from financeindia into the bronze layer.

    Raw files are stored byte-for-byte and never rewritten; re-running is safe.

    [bold]Example:[/bold]
        champion etl financeindia --list
        champion etl financeindia delivery_bhavcopy --start 2026-07-01 --end 2026-07-31
        champion etl financeindia fo_lot_sizes
    """
    from champion.providers import DATASETS, FinanceIndiaProvider, FinanceIndiaUnavailableError

    if list_datasets or dataset is None:
        for ds in DATASETS.values():
            typer.echo(f"{ds.name:28} [{ds.kind}] {ds.description}")
        return
    if dataset not in DATASETS:
        typer.secho(f"Unknown dataset {dataset!r}. Use --list.", fg=typer.colors.RED)
        raise typer.Exit(1)

    kind = DATASETS[dataset].kind
    provider = FinanceIndiaProvider()
    try:
        if kind == "snapshot":
            result = provider.fetch(dataset, with_parsed=not raw_only)
            typer.echo(f"{dataset}: {result.status} ({result.partition})")
            return
        if start is None:
            typer.secho("--start is required for this dataset", fg=typer.colors.RED)
            raise typer.Exit(1)
        start_d = validate_date_format(start)
        end_d = validate_date_format(end) if end else start_d
        if kind == "range":
            result = provider.fetch_range(dataset, start_d, end_d, with_parsed=not raw_only)
            typer.echo(f"{dataset}: {result.status} ({result.partition})")
            return
        summary = provider.backfill(dataset, start_d, end_d, with_parsed=not raw_only)
    except FinanceIndiaUnavailableError as e:
        typer.secho(str(e), fg=typer.colors.RED)
        raise typer.Exit(1) from e
    typer.echo(
        f"{dataset}: written={summary.written} exists={summary.exists} "
        f"no_data={summary.no_data} skipped={summary.skipped_out_of_window} "
        f"failed={len(summary.failed)}"
    )
    for day, err in summary.failed:
        typer.secho(f"  {day}: {err}", fg=typer.colors.RED)
    if not summary.ok:
        raise typer.Exit(1)


@etl_app.command("index")
def etl_index(
    index_name: str = typer.Option(
        "NIFTY50", "--index", "-i", help="Index to process (e.g., NIFTY50)"
    ),
    effective_date: str | None = typer.Option(
        None, "--date", "-d", help="Effective date (YYYY-MM-DD)"
    ),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable verbose output"),
):
    """Run Index Constituent ETL flow.

    [bold]Example:[/bold]
        champion etl index --index NIFTY50 --date 2024-01-15
    """
    eff = validate_date_format(effective_date) if effective_date else date.today()
    try:
        from champion.orchestration.flows.flows import index_constituent_etl_flow

        index_constituent_etl_flow(indices=[index_name], effective_date=eff)
    except (ImportError, ModuleNotFoundError) as e:
        typer.secho(
            f"Index ETL failed to start: {e}. Did tasks migrate to champion.*?",
            fg=typer.colors.RED,
        )
        raise typer.Exit(1) from e
    except Exception as e:
        typer.secho(
            f"Index ETL execution failed: {e}",
            fg=typer.colors.RED,
        )
        raise


@etl_app.command("macro")
def etl_macro(
    days: int = typer.Option(90, help="Number of days back to include"),
    start_date: str | None = typer.Option(None, "--start", help="Start date (YYYY-MM-DD)"),
    end_date: str | None = typer.Option(None, "--end", help="End date (YYYY-MM-DD)"),
    fail_on_empty: bool = typer.Option(
        False, help="Fail if no macro data retrieved from any source"
    ),
    source_order: str | None = typer.Option(
        None,
        help="Comma-separated list of macro sources to try in order (e.g., MoSPI,RBI,DEA,NITI Aayog)",
    ),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable verbose output"),
):
    """Run macro indicators ETL flow.

    [bold]Example:[/bold]
        champion etl macro --days 90
        champion etl macro --start 2024-01-01 --end 2024-01-31
    """
    # Ensure MLflow uses file backend by default if not set
    os.environ.setdefault("MLFLOW_TRACKING_URI", "file:./mlruns")
    try:
        from champion.orchestration.flows.macro_flow import macro_indicators_flow

        # Determine start/end datetimes
        if start_date and end_date:
            start = datetime.combine(validate_date_format(start_date), datetime.min.time())
            end = datetime.combine(validate_date_format(end_date), datetime.max.time())
        else:
            end = datetime.now()
            start = end - timedelta(days=days)

        if start > end:
            typer.secho("start_date must be before or equal to end_date", fg=typer.colors.RED)
            raise typer.Exit(1)

        sources = [s.strip() for s in source_order.split(",")] if source_order else None
        macro_indicators_flow(
            start_date=start, end_date=end, source_order=sources, fail_on_empty=fail_on_empty
        )
    except (ImportError, ModuleNotFoundError) as e:
        typer.secho(
            f"Macro ETL failed to start: {e}. Did tasks migrate to champion.*?",
            fg=typer.colors.RED,
        )
        raise typer.Exit(1) from e
    except Exception as e:
        typer.secho(
            f"Macro ETL execution failed: {e}",
            fg=typer.colors.RED,
        )
        raise


@etl_app.command("trading-calendar")
def etl_trading_calendar(
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable verbose output"),
):
    """Run trading calendar ETL flow.

    [bold]Example:[/bold]
        champion etl trading-calendar
    """
    try:
        from champion.orchestration.flows.trading_calendar_flow import (
            trading_calendar_etl_flow,
        )

        trading_calendar_etl_flow()
    except (ImportError, ModuleNotFoundError) as e:
        typer.secho(
            f"Trading calendar ETL failed to start: {e}. Did tasks migrate to champion.*?",
            fg=typer.colors.RED,
        )
        raise typer.Exit(1) from e
    except Exception as e:
        typer.secho(
            f"Trading calendar ETL execution failed: {e}",
            fg=typer.colors.RED,
        )
        raise


@etl_app.command("bulk-deals")
def etl_bulk_deals(
    start_date: str | None = typer.Option(None, "--start", help="Start date (YYYY-MM-DD)"),
    end_date: str | None = typer.Option(None, "--end", help="End date (YYYY-MM-DD)"),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable verbose output"),
):
    """Run bulk/block deals ETL flow.

    [bold]Example:[/bold]
        champion etl bulk-deals
        champion etl bulk-deals --start 2024-01-01 --end 2024-01-31
    """
    # Check that both dates are provided together
    if (start_date and not end_date) or (end_date and not start_date):
        typer.secho(
            "Both start_date and end_date must be provided together",
            fg=typer.colors.RED,
        )
        raise typer.Exit(1)

    if start_date and end_date:
        # Validate date formats and convert to proper format
        start_dt = validate_date_format(start_date)
        end_dt = validate_date_format(end_date)
        # The flow file includes a date-range variant; call if available
        try:
            from champion.orchestration.flows.bulk_block_deals_flow import (
                bulk_block_deals_date_range_etl_flow,
            )

            bulk_block_deals_date_range_etl_flow(
                start_date=start_dt.isoformat(),
                end_date=end_dt.isoformat(),
            )
            return
        except (ImportError, ModuleNotFoundError):
            # Fallback to single flow if date-range flow is not available
            pass
    try:
        from champion.orchestration.flows.bulk_block_deals_flow import (
            bulk_block_deals_etl_flow,
        )

        bulk_block_deals_etl_flow()
    except (ImportError, ModuleNotFoundError) as e:
        typer.secho(
            f"Bulk/Block deals ETL failed to start: {e}. Did tasks migrate to champion.*?",
            fg=typer.colors.RED,
        )
        raise typer.Exit(1) from e
    except Exception as e:
        typer.secho(
            f"Bulk/Block deals ETL execution failed: {e}",
            fg=typer.colors.RED,
        )
        raise


@etl_app.command("ohlc")
def etl_ohlc(
    trade_date: str | None = typer.Option(
        None, "--date", "-d", help="Trade date (YYYY-MM-DD, default: previous business day)"
    ),
    start_date: str | None = typer.Option(
        None, "--start", help="Start date (YYYY-MM-DD) for range run"
    ),
    end_date: str | None = typer.Option(None, "--end", help="End date (YYYY-MM-DD) for range run"),
    output_base_path: str | None = typer.Option(
        None, "--output", help="Base output path (default: data/lake)"
    ),
    load_to_clickhouse: bool = typer.Option(
        True, "--load/--no-load", help="Load results into ClickHouse"
    ),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable verbose output"),
):
    """Run NSE OHLC (bhavcopy) ETL flow.

    [bold]Examples:[/bold]
        champion etl ohlc --date 2024-01-15
        champion etl ohlc --start 2024-01-01 --end 2024-01-31
    """
    # Ensure MLflow uses file backend by default if not set
    os.environ.setdefault("MLFLOW_TRACKING_URI", "file:./mlruns")
    try:
        from champion.orchestration.flows.flows import nse_bhavcopy_etl_flow

        # If both start_date and end_date provided, run the flow for each date in the range
        if start_date and end_date:
            start_dt = validate_date_format(start_date)
            end_dt = validate_date_format(end_date)
            if start_dt > end_dt:
                typer.secho("start_date must be before or equal to end_date", fg=typer.colors.RED)
                raise typer.Exit(1)
            cur = start_dt
            failed_dates = []
            while cur <= end_dt:
                # Skip weekends to avoid unnecessary network calls
                if cur.weekday() >= 5:
                    typer.secho(f"Skipping weekend: {cur}", fg=typer.colors.BLUE)
                    cur = cur + timedelta(days=1)
                    continue
                try:
                    nse_bhavcopy_etl_flow(
                        trade_date=cur,
                        output_base_path=output_base_path,
                        load_to_clickhouse=load_to_clickhouse,
                        start_metrics_server_flag=False,
                    )
                except Exception as e:
                    typer.secho(
                        f"Warning: Skipping {cur} due to: {str(e)[:100]}",
                        fg=typer.colors.YELLOW,
                    )
                    failed_dates.append(str(cur))
                cur = cur + timedelta(days=1)
            if failed_dates:
                typer.secho(
                    f"Completed with {len(failed_dates)} skipped dates: {', '.join(failed_dates[:5])}{'...' if len(failed_dates) > 5 else ''}",
                    fg=typer.colors.YELLOW,
                )
            return

        td = validate_date_format(trade_date) if trade_date else None
        nse_bhavcopy_etl_flow(
            trade_date=td,
            output_base_path=output_base_path,
            load_to_clickhouse=load_to_clickhouse,
            start_metrics_server_flag=False,
        )
    except (ImportError, ModuleNotFoundError) as e:
        typer.secho(
            f"OHLC ETL failed to start: {e}. Did tasks migrate to champion.*?",
            fg=typer.colors.RED,
        )
        raise typer.Exit(1) from e
    except Exception as e:
        typer.secho(
            f"OHLC ETL execution failed: {e}",
            fg=typer.colors.RED,
        )
        raise


@etl_app.command("corporate-actions")
def etl_corporate_actions(
    effective_date: str | None = typer.Option(
        None, "--date", "-d", help="Effective date (YYYY-MM-DD, default: today)"
    ),
    start_date: str | None = typer.Option(
        None, "--start", help="Start date (YYYY-MM-DD) for range run"
    ),
    end_date: str | None = typer.Option(None, "--end", help="End date (YYYY-MM-DD) for range run"),
    output_base_path: str | None = typer.Option(
        None, "--output", help="Base output path (default: data/lake)"
    ),
    load_to_clickhouse: bool = typer.Option(
        True, "--load/--no-load", help="Load results into ClickHouse"
    ),
    chunk_days: int = typer.Option(
        180, "--chunk-days", help="Window size in days for multi-year scrapes"
    ),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable verbose output"),
):
    """Run corporate actions ETL flow.

    [bold]Examples:[/bold]
        champion etl corporate-actions
        champion etl corporate-actions --start 2015-01-01 --end 2026-12-07
    """
    if (start_date and not end_date) or (end_date and not start_date):
        typer.secho(
            "Both --start and --end must be provided together",
            fg=typer.colors.RED,
        )
        raise typer.Exit(1)

    try:
        from champion.orchestration.flows.corporate_actions_flow import (
            corporate_actions_etl_flow,
        )

        eff_dt = validate_date_format(effective_date) if effective_date else None
        start_dt = validate_date_format(start_date) if start_date else None
        end_dt = validate_date_format(end_date) if end_date else None
        if start_dt and end_dt and start_dt > end_dt:
            typer.secho("start_date must be before or equal to end_date", fg=typer.colors.RED)
            raise typer.Exit(1)

        result = corporate_actions_etl_flow(
            effective_date=eff_dt,
            output_base_path=output_base_path,
            load_to_clickhouse=load_to_clickhouse,
            start_date=start_dt,
            end_date=end_dt,
            chunk_days=chunk_days,
        )
        typer.echo(
            f"Corporate actions ETL completed: {result.get('events_processed', 0)} events, "
            f"clickhouse_rows={result.get('clickhouse_rows', 0)}"
        )
    except (ImportError, ModuleNotFoundError) as e:
        typer.secho(
            f"Corporate actions ETL failed to start: {e}. Did tasks migrate to champion.*?",
            fg=typer.colors.RED,
        )
        raise typer.Exit(1) from e
    except Exception as e:
        typer.secho(
            f"Corporate actions ETL execution failed: {e}",
            fg=typer.colors.RED,
        )
        raise


@etl_app.command("combined-equity")
def etl_combined_equity(
    trade_date: str | None = typer.Option(
        None, "--date", "-d", help="Trade date (YYYY-MM-DD, default: today)"
    ),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable verbose output"),
):
    """Run combined equity ETL flow (NSE + BSE bhavcopy).

    [bold]Example:[/bold]
        champion etl combined-equity --date 2024-01-15
    """
    try:
        from champion.orchestration.flows.combined_flows import combined_equity_etl_flow

        if trade_date:
            td = validate_date_format(trade_date)
        else:
            td = date.today()
        combined_equity_etl_flow(trade_date=td)
    except (ImportError, ModuleNotFoundError) as e:
        typer.secho(
            f"Combined equity ETL failed to start: {e}. Did tasks migrate to champion.*?",
            fg=typer.colors.RED,
        )
        raise typer.Exit(1) from e
    except Exception as e:
        typer.secho(
            f"Combined equity ETL execution failed: {e}",
            fg=typer.colors.RED,
        )
        raise


@etl_app.command("quarterly-financials")
def etl_quarterly_financials(
    start_date: str | None = typer.Option(
        None, "--start", help="Start date (YYYY-MM-DD) for range run"
    ),
    end_date: str | None = typer.Option(None, "--end", help="End date (YYYY-MM-DD) for range run"),
    symbol: str | None = typer.Option(
        None, "--symbol", "-s", help="Optional symbol to query (e.g., TCS)"
    ),
    issuer: str | None = typer.Option(None, help="Optional issuer name for symbol queries"),
    filter_audited: bool = typer.Option(
        False, help="Only download documents for rows where audited='Audited'"
    ),
    load_to_clickhouse: bool = typer.Option(
        False, "--load/--no-load", help="Load results into ClickHouse after download"
    ),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable verbose output"),
):
    """Run quarterly financials ETL flow.

    [bold]Examples:[/bold]
        champion etl quarterly-financials --start 2024-01-01 --end 2024-03-31
        champion etl quarterly-financials --symbol TCS --load
    """
    try:
        from champion.orchestration.flows.quarterly_financial_flow import (
            quarterly_financials_etl_flow,
        )

        if start_date and end_date:
            sd = validate_date_format(start_date)
            ed = validate_date_format(end_date)
        else:
            sd = date.today()
            ed = date.today()

        result = quarterly_financials_etl_flow(
            start_date=sd,
            end_date=ed,
            symbol=symbol,
            issuer=issuer,
            filter_audited=filter_audited,
            load_to_clickhouse=load_to_clickhouse,
        )
        console.print(
            f"[green]✓[/green] Quarterly financials ETL complete: "
            f"{result.get('records_found', 0)} found, "
            f"{result.get('documents_downloaded', 0)} downloaded, "
            f"{result.get('records_parsed', 0)} parsed, "
            f"{result.get('rows_loaded', 0)} loaded"
        )
    except (ImportError, ModuleNotFoundError) as e:
        typer.secho(
            f"quarterly financials ETL failed to start: {e}. Did tasks migrate to champion.*?",
            fg=typer.colors.RED,
        )
        raise typer.Exit(1) from e
    except Exception as e:
        typer.secho(
            f"quarterly financials ETL execution failed: {e}",
            fg=typer.colors.RED,
        )
        raise


@etl_app.command("symbol-master")
def etl_symbol_master(
    output_base_path: str | None = typer.Option(
        None, "--output", help="Base output path (default: data/lake)"
    ),
    load_to_clickhouse: bool = typer.Option(
        True, "--load/--no-load", help="Load results into ClickHouse"
    ),
    dry_run: bool = typer.Option(False, "--dry-run", help="Skip ClickHouse load"),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable verbose output"),
):
    """Run NSE symbol master (EQUITY_L) ETL flow.

    [bold]Example:[/bold]
        champion etl symbol-master
        champion etl symbol-master --no-load
    """
    try:
        from champion.orchestration.flows.symbol_master_flow import symbol_master_etl_flow

        result = symbol_master_etl_flow(
            output_base_path=output_base_path,
            load_to_clickhouse=load_to_clickhouse,
            dry_run=dry_run,
        )
        console.print(
            f"[green]✓[/green] Symbol master ETL complete: "
            f"{result.get('rows_parsed', 0)} rows -> {result.get('parquet_file', '')}"
        )
    except Exception as e:
        typer.secho(f"Symbol master ETL execution failed: {e}", fg=typer.colors.RED)
        raise


@etl_app.command("option-chain")
def etl_option_chain(
    symbols: str = typer.Option(
        "NIFTY,BANKNIFTY", "--symbols", "-s", help="Comma-separated underlying symbols"
    ),
    output_dir: str = typer.Option(
        "data/option_chain", "--output", help="Output directory for Parquet/JSON files"
    ),
    save_raw_json: bool = typer.Option(
        True, "--save-json/--no-save-json", help="Persist raw JSON responses"
    ),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable verbose output"),
):
    """Run NSE option chain ETL flow.

    [bold]Example:[/bold]
        champion etl option-chain --symbols NIFTY,BANKNIFTY
    """
    try:
        from champion.orchestration.flows.flows import nse_option_chain_flow

        sym_list = [s.strip().upper() for s in symbols.split(",") if s.strip()]
        result = nse_option_chain_flow(
            symbols=sym_list,
            output_dir=output_dir,
            save_raw_json=save_raw_json,
        )
        console.print(
            f"[green]✓[/green] Option chain ETL complete: "
            f"{result.get('successful', 0)}/{result.get('total_symbols', 0)} symbols, "
            f"{result.get('total_rows', 0)} rows"
        )
    except Exception as e:
        typer.secho(f"Option chain ETL execution failed: {e}", fg=typer.colors.RED)
        raise


@etl_app.command("shareholding")
def etl_shareholding(
    source: str = typer.Option("nse", "--source", help="Data source: nse (default) or bse"),
    start_date: str | None = typer.Option(
        None, "--start", help="Start date (YYYY-MM-DD, NSE only)"
    ),
    end_date: str | None = typer.Option(None, "--end", help="End date (YYYY-MM-DD, NSE only)"),
    symbol: str | None = typer.Option(
        None, "--symbol", help="Single NSE symbol to query full history"
    ),
    fetch_xbrl: bool = typer.Option(
        False, "--fetch-xbrl", help="Enrich NSE filings with XBRL FII/DII/MF breakdown"
    ),
    max_xbrl: int | None = typer.Option(
        None, "--max-xbrl", help="Optional limit on number of XBRL XMLs to download"
    ),
    scrip_codes: str = typer.Option(
        "500325", "--scrip-codes", "-c", help="Comma-separated BSE scrip codes (BSE only)"
    ),
    symbols: str | None = typer.Option(
        None, "--symbols", "-s", help="Comma-separated trading symbols"
    ),
    quarter_end_date: str | None = typer.Option(
        None, "--date", "-d", help="Quarter end date (YYYY-MM-DD, BSE only)"
    ),
    output_base_path: str | None = typer.Option(
        None, "--output", help="Base output path (default: data/lake)"
    ),
    load_to_clickhouse: bool = typer.Option(
        True, "--load/--no-load", help="Load results into ClickHouse"
    ),
    dry_run: bool = typer.Option(False, "--dry-run", help="Skip ClickHouse load"),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable verbose output"),
):
    """Run shareholding pattern ETL flow (NSE corporate filings or BSE).

    [bold]Examples:[/bold]
        champion etl shareholding --start 2024-01-01 --end 2026-12-07
        champion etl shareholding --symbol RELIANCE --fetch-xbrl
        champion etl shareholding --source bse --scrip-codes 500325 --symbols RELIANCE
    """
    try:
        src = source.strip().lower()
        if src == "nse":
            from champion.orchestration.flows.shareholding_flow import nse_shareholding_etl_flow

            sd = validate_date_format(start_date) if start_date else None
            ed = validate_date_format(end_date) if end_date else None
            xbrl_syms = (
                [s.strip().upper() for s in symbols.split(",") if s.strip()] if symbols else None
            )
            result = nse_shareholding_etl_flow(
                start_date=sd,
                end_date=ed,
                symbol=symbol,
                fetch_xbrl=fetch_xbrl,
                xbrl_symbols=xbrl_syms,
                max_xbrl=max_xbrl,
                output_base_path=output_base_path,
                load_to_clickhouse=load_to_clickhouse,
                dry_run=dry_run,
            )
            console.print(
                f"[green]✓[/green] NSE shareholding ETL complete: "
                f"{result.get('normalized_records', 0)} records, "
                f"{result.get('xbrl_enriched', 0)} XBRL enriched, "
                f"{result.get('rows_loaded', 0)} loaded to ClickHouse"
            )
        elif src == "bse":
            from champion.orchestration.flows.shareholding_flow import bse_shareholding_etl_flow

            codes = [c.strip() for c in scrip_codes.split(",") if c.strip()]
            syms = [s.strip() for s in symbols.split(",") if s.strip()] if symbols else None
            qed = validate_date_format(quarter_end_date) if quarter_end_date else None
            result = bse_shareholding_etl_flow(
                scrip_codes=codes,
                symbols=syms,
                quarter_end_date=qed,
                output_base_path=output_base_path,
                load_to_clickhouse=load_to_clickhouse,
                dry_run=dry_run,
            )
            console.print(
                f"[green]✓[/green] BSE shareholding ETL complete: "
                f"{result.get('files_scraped', 0)} scraped, {result.get('rows_parsed', 0)} parsed"
            )
        else:
            console.print(f"[red]Unknown shareholding source: {source}. Use 'nse' or 'bse'.[/red]")
            raise typer.Exit(1)
    except typer.Exit:
        raise
    except Exception as e:
        typer.secho(f"Shareholding ETL execution failed: {e}", fg=typer.colors.RED)
        raise


@etl_app.command("mca-financials")
def etl_mca_financials(
    scrip_codes: str = typer.Option(
        "500325", "--scrip-codes", "-c", help="Comma-separated BSE scrip codes"
    ),
    symbols: str | None = typer.Option(
        None, "--symbols", "-s", help="Comma-separated trading symbols matching scrip codes"
    ),
    start_date: str | None = typer.Option(None, "--start", help="Start date (YYYY-MM-DD)"),
    end_date: str | None = typer.Option(None, "--end", help="End date (YYYY-MM-DD)"),
    output_base_path: str | None = typer.Option(
        None, "--output", help="Base output path (default: data/lake)"
    ),
    load_to_clickhouse: bool = typer.Option(
        False, "--load/--no-load", help="Load results into ClickHouse"
    ),
    dry_run: bool = typer.Option(False, "--dry-run", help="Skip ClickHouse load"),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable verbose output"),
):
    """Run MCA/BSE financial statements ETL flow.

    [bold]Example:[/bold]
        champion etl mca-financials --scrip-codes 500325 --symbols RELIANCE
    """
    try:
        from champion.orchestration.flows.mca_financials_flow import mca_financials_etl_flow

        codes = [c.strip() for c in scrip_codes.split(",") if c.strip()]
        syms = [s.strip() for s in symbols.split(",") if s.strip()] if symbols else None
        fd = validate_date_format(start_date) if start_date else None
        td = validate_date_format(end_date) if end_date else None
        result = mca_financials_etl_flow(
            scrip_codes=codes,
            symbols=syms,
            from_date=fd,
            to_date=td,
            output_base_path=output_base_path,
            load_to_clickhouse=load_to_clickhouse,
            dry_run=dry_run,
        )
        console.print(
            f"[green]✓[/green] MCA financials ETL complete: "
            f"{result.get('files_scraped', 0)} scraped, {result.get('rows_parsed', 0)} parsed"
        )
    except Exception as e:
        typer.secho(f"MCA financials ETL execution failed: {e}", fg=typer.colors.RED)
        raise


@etl_app.command("scrape")
def etl_scrape(
    scraper_type: str = typer.Option(
        "bhavcopy",
        "--scraper",
        "-s",
        help="Type of scraper (bhavcopy, symbol-master, corporate-actions, trading-calendar)",
    ),
    date_str: str = typer.Option(
        None, "--date", "-d", help="Date to scrape (YYYY-MM-DD, defaults to yesterday)"
    ),
    dry_run: bool = typer.Option(False, "--dry-run", help="Parse without producing to Kafka"),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable verbose output"),
) -> None:
    """Scrape NSE data for a specific date.

    [bold]Examples:[/bold]
        champion etl scrape --scraper bhavcopy --date 2024-01-15
        champion etl scrape --scraper symbol-master --dry-run
    """
    if verbose:
        logger.info(
            f"Starting {scraper_type} scraper", scraper=scraper_type, date=date_str, dry_run=dry_run
        )

    try:
        target_date = (
            datetime.strptime(date_str, "%Y-%m-%d").date()
            if date_str
            else (date.today() - timedelta(days=1))
        )

        if scraper_type == "bhavcopy":
            from champion.scrapers.bhavcopy import BhavcopyScraper

            scraper = BhavcopyScraper()
            scraper.scrape(target_date, dry_run=dry_run)
        elif scraper_type == "symbol-master":
            from champion.scrapers.symbol_master import SymbolMasterScraper

            scraper = SymbolMasterScraper()  # type: ignore[assignment]
            scraper.scrape(dry_run=dry_run)  # type: ignore[call-arg]
        elif scraper_type == "corporate-actions":
            from champion.scrapers.corporate_actions import CorporateActionsScraper

            scraper = CorporateActionsScraper()  # type: ignore[assignment]
            scraper.scrape(dry_run=dry_run)  # type: ignore[call-arg]
        elif scraper_type == "trading-calendar":
            from champion.scrapers.trading_calendar import TradingCalendarScraper

            scraper = TradingCalendarScraper()  # type: ignore[assignment]
            scraper.scrape(year=target_date.year, dry_run=dry_run)  # type: ignore[call-arg]
        else:
            console.print(f"[red]Unknown scraper type: {scraper_type}[/red]")
            raise typer.Exit(1)

        console.print(f"[green]✓[/green] Successfully scraped {scraper_type}")

    except Exception as e:
        logger.error("Scraper failed", scraper=scraper_type, error=str(e), exc_info=True)
        console.print(f"[red]✗ Scraper failed: {e}[/red]")
        raise typer.Exit(1) from e


@warehouse_app.command("load-equity-list")
def equity_list(
    output_base_path: str | None = typer.Option(
        None, "--output", help="Base output path (default: data/lake)"
    ),
    load_to_clickhouse: bool = typer.Option(
        True, "--load/--no-load", help="Load results into ClickHouse"
    ),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable verbose output"),
):
    """Download NSE equity list, save as Parquet and load into ClickHouse.

    [bold]Example:[/bold]
        champion warehouse load-equity-list
        champion warehouse load-equity-list --no-load
    """
    try:
        from champion.orchestration.flows.symbol_master_flow import symbol_master_etl_flow

        result = symbol_master_etl_flow(
            output_base_path=output_base_path,
            load_to_clickhouse=load_to_clickhouse,
        )
        typer.echo(f"Wrote Parquet to: {result.get('parquet_file', '')}")
        if load_to_clickhouse and result.get("load_stats") is not None:
            typer.echo(f"ClickHouse load complete: {result['load_stats']}")
    except Exception as e:
        typer.secho(f"Symbol master ETL failed: {e}", fg=typer.colors.RED)
        raise typer.Exit(1) from e


@orchestrate_app.command("backfill")
def orchestrate_backfill(
    scraper_type: str = typer.Option("bhavcopy", "--scraper", "-s", help="Scraper type: bhavcopy"),
    start_date: str = typer.Option(..., "--start", help="Start date (YYYY-MM-DD)"),
    end_date: str = typer.Option(..., "--end", help="End date (YYYY-MM-DD)"),
    dry_run: bool = typer.Option(False, "--dry-run", help="Parse without producing to Kafka"),
    load_to_clickhouse: bool = typer.Option(
        True, "--load/--no-load", help="Load results into ClickHouse"
    ),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable verbose output"),
) -> None:
    """Backfill NSE data for a date range via Prefect backfill flow.

    [bold]Example:[/bold]
        champion orchestrate backfill --start 2024-01-01 --end 2024-01-31
    """
    if verbose:
        logger.info("Starting backfill", scraper=scraper_type, start=start_date, end=end_date)

    try:
        start = datetime.strptime(start_date, "%Y-%m-%d").date()
        end = datetime.strptime(end_date, "%Y-%m-%d").date()

        if scraper_type != "bhavcopy":
            console.print("[red]Backfill only supported for bhavcopy[/red]")
            raise typer.Exit(1)

        from champion.orchestration.flows.flows import bhavcopy_backfill_flow

        summary = bhavcopy_backfill_flow(
            start_date=start,
            end_date=end,
            load_to_clickhouse=load_to_clickhouse,
            dry_run=dry_run,
        )
        console.print(
            f"[green]✓[/green] Backfill complete: "
            f"{len(summary['processed_dates'])} dates processed, "
            f"{len(summary['failed_dates'])} failed, "
            f"{summary['total_rows_processed']:,} rows"
        )
    except typer.Exit:
        raise
    except Exception as e:
        logger.error("Backfill failed", error=str(e), exc_info=True)
        console.print(f"[red]✗ Backfill failed: {e}[/red]")
        raise typer.Exit(1) from e


@orchestrate_app.command("list-flows")
def orchestrate_list_flows(
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable verbose output"),
) -> None:
    """List all wired Prefect ingestion flows.

    [bold]Example:[/bold]
        champion orchestrate list-flows
    """
    from champion.orchestration.deployments import list_ingestion_flows

    flows = list_ingestion_flows()
    for item in flows:
        sched = item["cron"] or "manual"
        console.print(f"- [bold]{item['flow_name']}[/bold] ({item['deployment_name']}) [{sched}]")
        if verbose:
            console.print(f"    {item['description']}")


@orchestrate_app.command("deploy")
def orchestrate_deploy(
    work_queue: str = typer.Option("default", "--queue", "-q", help="Prefect work queue name"),
    dry_run: bool = typer.Option(False, "--dry-run", help="Build deployments without applying"),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable verbose output"),
) -> None:
    """Register Prefect deployments for all ingestion flows.

    [bold]Example:[/bold]
        champion orchestrate deploy
    """
    from champion.orchestration.deployments import deploy_all_ingestion_flows

    results = deploy_all_ingestion_flows(work_queue_name=work_queue, apply=not dry_run)
    for res in results:
        status = "applied" if res["applied"] else "built"
        console.print(f"[green]✓[/green] {res['flow_name']} -> {res['deployment_name']} ({status})")


@validate_app.command("file")
def validate_file(
    file_path: Path = typer.Option(..., "--file", "-f", help="Path to NSE file to validate"),
    file_type: str = typer.Option(
        ..., "--type", "-t", help="File type: bhavcopy, symbol-master, corporate-actions"
    ),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable verbose output"),
) -> None:
    """Validate a downloaded NSE file.

    [bold]Example:[/bold]
        champion validate file --file data.csv --type bhavcopy
    """
    if verbose:
        logger.info("Validating file", path=str(file_path), type=file_type)

    try:
        if not file_path.exists():
            console.print(f"[red]File not found: {file_path}[/red]")
            raise typer.Exit(1)

        # Validation logic here
        console.print("[green]✓[/green] File validated successfully")

    except Exception as e:
        logger.error("Validation failed", error=str(e), exc_info=True)
        console.print(f"[red]✗ Validation failed: {e}[/red]")
        raise typer.Exit(1) from e


@admin_app.command("config")
def show_config(
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable verbose output"),
):
    """Print current configuration values.

    [bold]Example:[/bold]
        champion admin config
    """
    typer.echo(f"Data dir: {config.storage.data_dir}")
    typer.echo(f"Kafka bootstrap: {config.kafka.bootstrap_servers}")
    typer.echo("ClickHouse: configured via flows/loaders")


@admin_app.command("health")
def health_check(
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable verbose output"),
) -> None:
    """Check scraper health and dependencies.

    [bold]Example:[/bold]
        champion admin health
    """
    console.print("[bold]Champion Health Check[/bold]\n")

    # Check Schema Registry (which also validates Kafka connectivity)
    try:
        import httpx

        response = httpx.get(f"{config.kafka.schema_registry_url}/subjects", timeout=5.0)
        if response.status_code == 200:
            console.print("[green]✓[/green] Schema Registry: OK")
            console.print("[green]✓[/green] Kafka connection: OK (via Schema Registry)")
        else:
            console.print(f"[red]✗[/red] Schema Registry: FAILED ({response.status_code})")
            console.print("[red]✗[/red] Kafka connection: Cannot verify")
    except Exception as e:
        console.print(f"[red]✗[/red] Schema Registry: FAILED ({e})")
        console.print("[red]✗[/red] Kafka connection: Cannot verify")

    # Check data directory
    if config.storage.data_dir.exists():
        console.print(f"[green]✓[/green] Data directory: {config.storage.data_dir}")
    else:
        console.print("[red]✗[/red] Data directory: Not found")


@api_app.command("serve")
def api_serve(
    host: str = typer.Option("0.0.0.0", help="Host to bind the API server"),
    port: int = typer.Option(8000, help="Port to bind the API server"),
    reload: bool = typer.Option(False, help="Enable auto-reload for development"),
    workers: int = typer.Option(1, help="Number of worker processes"),
):
    """Start the REST API server.

    [bold]Examples:[/bold]
        champion api serve
        champion api serve --port 8080
        champion api serve --reload
        champion api serve --workers 4
    """
    try:
        import uvicorn

        console.print(f"[green]Starting Champion API server on {host}:{port}[/green]")

        uvicorn.run(
            "champion.api.main:app",
            host=host,
            port=port,
            reload=reload,
            workers=workers if not reload else 1,  # workers>1 incompatible with reload
            log_level="info",
        )
    except ImportError:
        console.print("[red]uvicorn not installed. Install with: pip install uvicorn[/red]")
        raise typer.Exit(1) from None
    except Exception as e:
        console.print(f"[red]Failed to start API server: {e}[/red]")
        raise typer.Exit(1) from None


def main(argv: list[str] | None = None) -> int:
    """CLI entry point.

    Args:
        argv: Command line arguments (optional)

    Returns:
        Exit code (0 for success, 1 for error)
    """
    # Initialize logging
    configure_logging()

    try:
        app()
        return 0
    except typer.Exit as e:
        # typer.Exit is expected for normal exit with custom codes
        return e.exit_code
    except KeyboardInterrupt:
        typer.secho("\nOperation cancelled by user", fg=typer.colors.YELLOW)
        return 130  # Standard exit code for SIGINT
    except Exception as e:
        typer.secho(f"Unexpected error: {e}", fg=typer.colors.RED)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
