# CLI usage

```bash
champion --help                 # command groups
champion <group> --help         # commands in a group
```

On Windows set `PYTHONUTF8=1` first. Groups: `etl`, `research`, `orchestrate`,
`validate`, `warehouse`, `api`, `admin`.

## `champion etl`

| Command | Purpose |
| --- | --- |
| `ohlc` | NSE bhavcopy prices |
| `combined-equity` | NSE + BSE bhavcopy |
| `symbol-master`, `trading-calendar`, `index` | Reference data |
| `corporate-actions`, `bulk-deals` | Actions and large deals |
| `quarterly-financials`, `mca-financials`, `shareholding` | Fundamentals and ownership |
| `macro` | RBI and MoSPI indicators |
| `option-chain`, `scrape` | Option chains, raw scrape for a date |
| `research-data` | Index membership, instrument profile, adjusted indicators |
| `financeindia` | Land raw `financeindia` datasets in bronze (`--list` shows them) |
| `financeindia-load` | Load delivery %, index valuation, flags, FII/DII, sectors into ClickHouse |

```bash
champion etl ohlc
champion etl financeindia delivery_bhavcopy --start 2026-07-01 --end 2026-07-31
champion etl financeindia-load --since 2025-01-01 --max-profiles 300
champion etl research-data --skip-indices
```

All loads skip data that is already stored.

## `champion research`

```bash
champion research screen --style blend --min-market-cap-cr 5000 --max-pe 25 --limit 20
champion research note RELIANCE --peers 6
champion research backtest --style momentum --top-n 20 --start 2017-01-01 [--no-cache] [--no-mlflow]
```

See [research layer](../02_implementation/research-layer.md) and
[backtesting](../02_implementation/backtesting.md).

## `champion orchestrate`

```bash
champion orchestrate list-flows
champion orchestrate deploy [--dry-run] [--queue default]
champion orchestrate backfill ...
```

See [Prefect orchestration](../02_implementation/prefect-orchestration.md).
