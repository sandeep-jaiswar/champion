# Prefect orchestration

Every ingestion and research load is a Prefect `@flow`. All of them are registered in one
place, `src/champion/orchestration/deployments.py` (`INGESTION_FLOWS`), which holds the
deployment name, cron schedule (Asia/Kolkata), parameters and tags.

## Running

```bash
./start.sh                       # starts the Prefect server (4200) and a Prefect agent
champion orchestrate list-flows  # what is registered
champion orchestrate deploy      # register or refresh all deployments (idempotent)
champion orchestrate deploy --dry-run
```

Deployments only **register** schedules. They run because an agent is polling the
`default` work queue; `start.sh` starts one (PID file `logs/pids/prefect-agent.pid`, log
`logs/prefect-agent.log`) and `./start.sh status` reports it. Without an agent nothing
scheduled executes. Re-applying deployments clears runs that were scheduled in the past,
so a freshly started agent does not fire a backlog.

A flow can also be run directly, for example `champion etl ohlc`, or on demand with
`prefect deployment run "<flow-name>/<deployment-name>"`.

## Schedules (weekdays unless noted, IST)

| Deployment | When | What |
| --- | --- | --- |
| `symbol-master-daily` | 08:30 | NSE symbol master |
| `nse-bhavcopy-daily` | 18:00 | NSE cash bhavcopy prices |
| `combined-equity-daily` | 18:15 | NSE + BSE with ISIN de-duplication |
| `corporate-actions-daily` | 18:30 | Corporate actions |
| `bulk-block-deals-daily` | 18:45 | Bulk and block deals |
| `financeindia-silver-daily` | 19:30 | Delivery %, index valuation, surveillance, FII/DII, sectors |
| `instrument-profile-daily` | 19:45 | One clean row per symbol with sector |
| `quarterly-financials-daily` | 20:00 | Filed quarterly results |
| `nse-shareholding-quarterly` | 20:00 | Shareholding patterns |
| `features-indicators-daily` | 21:00 | Split-adjusted indicators (incremental) |
| `factor-snapshot-daily` | 21:30 | Factor snapshot (skips an existing date) |
| `index-constituents-weekly` | Fri 19:00 | Index constituent weights |
| `index-membership-weekly` | Sat 19:00 | Index membership archive |
| `trading-calendar-monthly` | 1st, 07:00 | Trading calendar |

Manual-only deployments: `bhavcopy-backfill-manual`, `bse-only-daily`,
`raw-to-normalized-ohlc`, `bulk-block-deals-backfill`, `macro-indicators-weekly`,
`option-chain-intraday`, `mca-financials-manual`, `bse-shareholding-quarterly`.

## Idempotency

Flows are written so a re-run inserts nothing new: price loads skip a trade date already
stored, quarterly financials skip filings already ingested, macro loads drop identical
rows, and the research and `financeindia` flows check existing dates or symbols first. See
[../IDEMPOTENCY.md](../IDEMPOTENCY.md).

## Pitfalls

- `./stop.sh` kills every `python.exe`, including a background ETL. Wait for running loads.
- The first run of a deployment spends a few minutes importing `champion` before the flow
  body starts; it is not hung.
- After `quarterly-financials` loads new filings, rerun backtests with `--no-cache`.
