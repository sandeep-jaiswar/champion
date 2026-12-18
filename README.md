# Champion

A single-user, local-workstation platform for Indian-equity (NSE/BSE) market data and
research. It ingests exchange files into a raw-first lake and ClickHouse, computes
point-in-time factors, screens and backtests ideas, and serves everything through a
governed read-only API, an MCP server and a CLI.

Everything it produces is a research aid, **not investment advice**. There is no
portfolio or order layer. The research routes require no token and the API is meant for
`localhost` only (a separate JWT `/auth` router exists but does not guard them).

## What it does

| Area | What you get |
| --- | --- |
| **Ingestion** | NSE/BSE bhavcopy OHLC, symbol master, index membership, corporate actions, bulk/block deals, quarterly financials, shareholding, macro series, and `financeindia` datasets (delivery %, index valuation, surveillance flags, FII/DII flows, sectors) |
| **Storage** | Parquet lake (raw, bronze, normalized) plus ClickHouse tables, all re-run safe: every load skips what is already stored |
| **Research** | Split/bonus-adjusted prices, technical indicators, a point-in-time factor snapshot (quality, value, momentum, ownership), peer and stock screens, cited research notes |
| **Backtesting** | Point-in-time factor backtests on the [`bt`](https://github.com/pmorissette/bt) engine with Indian delivery costs, logged to MLflow |
| **Orchestration** | Prefect flows with cron schedules and a local agent |
| **Interfaces** | REST (`/api/v1/research/...`), a stdio MCP server, and the `champion` CLI |

## Principles

1. **Raw data is sacred.** Exchange files are landed byte for byte and never rewritten.
2. **Never insert the same data twice.** Each load first asks what is already stored.
3. **Point in time.** A filing is visible only from its `filing_date`, never its period end.
4. **Financial correctness over convenience.** Raw prices stay unadjusted; adjustment is derived
   from corporate actions and validated against the ex-date price move.
5. **Governed access.** Research tools are read-only, bounded, allowlisted and carry lineage.
   No arbitrary SQL.

## Quick start

Requirements: Python 3.11+ (3.12 used), [Poetry](https://python-poetry.org/), ClickHouse
and Redis (started by `start.sh`; on Windows they run in WSL).

```bash
make setup                  # poetry install, local services, preflight checks (scripts/dev_setup.sh)
./start.sh                  # ClickHouse, Redis, MLflow, Prefect, Prefect agent, API, Grafana
./start.sh status           # what is up
./stop.sh                   # stop everything (kills every python.exe on the machine)
```

| Service | URL |
| --- | --- |
| Champion API (Swagger at `/docs`) | <http://127.0.0.1:8000> |
| Prefect UI | <http://127.0.0.1:4200> |
| MLflow | <http://127.0.0.1:5000> |
| ClickHouse HTTP | <http://127.0.0.1:8123> |
| Grafana / Prometheus | <http://127.0.0.1:3000> / <http://127.0.0.1:9091> |

On Windows set `PYTHONUTF8=1` before running ETL or CLI commands (MLflow logs emoji).

### Load data

```bash
champion etl ohlc                    # daily bhavcopy prices
champion etl quarterly-financials
champion etl research-data           # index membership, profiles, split-adjusted indicators
champion etl financeindia-load --since 2025-01-01   # delivery %, index valuation, flags, sectors
champion orchestrate deploy          # register all Prefect deployments (cron schedules)
```

`champion --help` lists every command group: `etl`, `research`, `orchestrate`, `validate`,
`warehouse`, `api`, `admin`.

### Research

```bash
champion research screen --style blend --min-market-cap-cr 5000 --max-pe 25
champion research note RELIANCE                      # cited Markdown note + JSON evidence pack
champion research backtest --style momentum --top-n 20 --start 2017-01-01
```

REST examples (all under `/api/v1/research`): `capabilities`, `price-history/{symbol}`,
`indicators/{symbol}`, `corporate-actions/{symbol}`, `indices`,
`indices/{name}/constituents`, `screen`. MCP tools: `resolve_instrument`,
`get_price_history`, `get_financials`, `get_corporate_actions`, `get_index_constituents`,
`get_macro_series`, `screen_peers`, `screen_stocks`, `get_data_lineage`.

## Repository layout

```text
src/champion/
  api/            FastAPI app and routers (research, ohlc, indicators, indices, ...)
  backtest/       bt-based engine, India cost model, factor panel, MLflow tracking
  research/       contracts, service, factors, adjustments, note builder, MCP server
  orchestration/  Prefect flows, tasks and the deployment registry
  providers/      financeindia bronze provider and silver parsers
  parsers/ scrapers/ storage/ warehouse/ validation/ features/ ml/   ingestion and platform code
warehouse/        ClickHouse DDL and compose files
schemas/          Avro / Parquet / reference-data schemas
native/           C++ desktop app and engine
monitoring/       Prometheus and Grafana config
docs/             documentation (start at docs/README.md)
tests/            unit and integration tests
```

## Development

```bash
poetry run pytest tests/unit tests/integration/research -q
poetry run ruff check src tests && poetry run ruff format --check src tests
make lint-md          # markdownlint over all docs
```

CI runs ruff (0.1.x), type checks and the test suite; keep the same ruff version locally.
Some `test_ml_models`, `test_validation_reporting` and one quarterly-flow wiring test fail
on a clean `main`; they are unrelated to the research code.

## Known limits

- Returns exclude dividends. Demergers and mergers are not adjusted.
- Ownership is promoter-only; FII/DII/MF holdings are not populated.
- Some macro series (RBI rate, IIP, GDP, CPI) are stale until their source is refreshed.
- NSE publishes surveillance files only for recent days, so history accumulates from now on.
- NSE and BSE restrict automated collection of their files. Keep request rates low and do
  not redistribute the data.

## Documentation

Start at [docs/README.md](docs/README.md). Useful pages:
[research layer](docs/02_implementation/research-layer.md),
[backtesting](docs/02_implementation/backtesting.md),
[financeindia provider](docs/02_implementation/financeindia-provider.md),
[Prefect orchestration](docs/02_implementation/prefect-orchestration.md),
[CLI usage](docs/03_user_guides/cli_usage.md),
[ClickHouse environment variables](CLICKHOUSE_ENV_CONFIG.md),
[security policy](SECURITY.md).
