# Getting started

## Prerequisites

- Python 3.11+ and [Poetry](https://python-poetry.org/)
- ClickHouse and Redis (`start.sh` starts them; on Windows they run inside WSL)
- Optional: Grafana and Prometheus for dashboards

## Install and start

```bash
make setup          # poetry install, local services, preflight checks
./start.sh          # ClickHouse, Redis, MLflow, Prefect, Prefect agent, API, Grafana
./start.sh status
```

Set `PYTHONUTF8=1` on Windows before running ETL or CLI commands. Configuration lives in
`.env` (ClickHouse variables are described in
[CLICKHOUSE_ENV_CONFIG.md](../../CLICKHOUSE_ENV_CONFIG.md)).

## First data load

```bash
champion etl symbol-master
champion etl ohlc                       # one trade date; see --help for ranges
champion etl research-data              # indices, profiles, adjusted indicators
champion etl financeindia-load --since 2025-01-01
champion orchestrate deploy             # register daily schedules
```

## First research query

```bash
champion research screen --style blend --limit 10
curl http://127.0.0.1:8000/api/v1/research/capabilities
```

Swagger is at <http://127.0.0.1:8000/docs>, Prefect at <http://127.0.0.1:4200>.

## Troubleshooting

- **A route returns 404**: the API process predates the code. Stop it by its PID in
  `logs/pids/api.pid`, then run `./start.sh`; it skips services that are already up.
- **`UnicodeEncodeError` from MLflow**: set `PYTHONUTF8=1`.
- **Scheduled flows never run**: check `./start.sh status` shows the Prefect agent as up.
- **Row counts look doubled**: `ReplacingMergeTree` tables merge lazily; query with `FINAL`.
- **`./stop.sh` killed a load**: it stops every `python.exe`. Wait for running ETL first.
