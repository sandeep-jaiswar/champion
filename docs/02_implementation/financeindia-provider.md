# financeindia provider

[financeindia](https://github.com/sandeep-jaiswar/financeindia) is a Rust client
for NSE and BSE public files. The provider in `champion.providers` lands its
datasets in the bronze layer of the local lake, following the principle that raw
data is immutable.

## Layout

```text
{data_dir}/lake/bronze/financeindia/{dataset}/{partition}/
├── raw.bin          exchange file, byte for byte, never rewritten
├── _meta.json       source method, UTC fetch time, size, SHA-256, row count
└── parsed.parquet   file parsed by financeindia, every column a string
```

Partitions are `trade_date=YYYY-MM-DD` for daily files,
`snapshot_date=YYYY-MM-DD` for the lot-size snapshot and
`from=YYYY-MM-DD_to=YYYY-MM-DD` for corporate actions. Typing, corporate-action
adjustment and enrichment belong to silver, not bronze.

## Datasets

| Dataset | Kind | Notes |
| --- | --- | --- |
| `bhav_copy_fo_legacy` | daily | F&O bhavcopy, 2000-06-12 to 2024-07-05 |
| `bhav_copy_equities_legacy` | daily | Equity bhavcopy, 1994-11-03 to 2024-07-05 |
| `delivery_bhavcopy` | daily | Delivery quantity and percentage |
| `mto_delivery` | daily | Security-wise delivery position |
| `daily_volatility` | daily | Margining volatility file |
| `surveillance_indicators` | daily | ASM/GSM style indicators |
| `participant_oi` | daily | Client, DII, FII and pro open interest |
| `participant_volume` | daily | Participant-wise volume |
| `mwpl` | daily | Only stocks near the position limit |
| `index_close_all` | daily | All index closes and valuation ratios |
| `bse_bhavcopy` | daily | BSE cash UDiFF bhavcopy |
| `bse_derivatives_bhavcopy` | daily | BSE derivatives UDiFF bhavcopy |
| `fo_lot_sizes` | snapshot | Current lot sizes only, no history |
| `corporate_actions_range` | range | Subject is free text, no adjustment factor |

## Usage

```bash
pip install "git+https://github.com/sandeep-jaiswar/financeindia@v0.5.0"   # 0.5.0 is not on PyPI (latest there is 0.2.2)
champion etl financeindia --list
champion etl financeindia delivery_bhavcopy --start 2026-07-01 --end 2026-07-31
champion etl financeindia fo_lot_sizes
champion etl financeindia corporate_actions_range --start 2026-07-01 --end 2026-07-10
```

```python
from datetime import date
from champion.providers import FinanceIndiaProvider

provider = FinanceIndiaProvider()
summary = provider.backfill("bse_bhavcopy", date(2026, 7, 1), date(2026, 7, 31))
```

## Behaviour

- Re-running is safe: a partition whose `raw.bin` exists is skipped. `raw.bin` is
  written last, so it also marks a partition as complete.
- Weekends are skipped, and dates outside a dataset's publication window are not
  requested. A holiday (HTTP 404 from the exchange) is counted as `no_data` and
  writes nothing. Other errors are collected and the backfill carries on.
- With parsing on, each date costs two requests (raw, then parsed). Use
  `--raw-only` for the lightest backfill.
- `financeindia` is imported lazily. An older release without the research-data
  endpoints raises `FinanceIndiaUnavailableError` with an upgrade hint.

## Silver layer: loading into ClickHouse

`champion etl financeindia-load` (flow `financeindia_silver_flow`) parses the bronze output
into typed ClickHouse tables. It fetches through the provider above, so raw files are still
kept byte for byte.

| Table | Content | History |
| --- | --- | --- |
| `delivery_daily` | Delivery quantity and % for every NSE security | 2022-06 onward |
| `index_valuation_daily` | Close, P/E, P/B and dividend yield for every NSE index | 2017 onward |
| `surveillance_daily` | GSM, ASM (long and short), ESM, pledge and other flags | recent days only; accumulates |
| `fii_dii_daily` | FII/FPI and DII cash-market buy, sell and net | latest day; accumulates |
| `nse_security_profile` | Sector, industry and sector P/E from the equity quote | one row per symbol |

```bash
champion etl financeindia-load --since 2025-01-01 --max-profiles 300
champion etl financeindia-load --skip nse_security_profile --skip surveillance_daily
```

Behaviour:

- **No re-inserts.** Each table first reads the dates it already holds and only requests
  the missing trading days. The trading calendar comes from `normalized_equity_ohlc`, so
  holidays never cost a request. A second run inserts nothing.
- **Polite requests.** Quote lookups are one at a time, 1.5 s apart, with back-off on
  throttling. If NSE keeps throttling, the loader stops and the next run continues with the
  symbols still missing.
- **Sector fallback.** `instrument_profile` uses the index-file sector first and the quote
  sector (`sector_source = 'nse_equity_quote'`) only for symbols no index lists.
- **Surveillance** cells equal to `100` mean "not flagged"; any other value is the stage.
- **Known gap.** NSE published the 2022-08-08 delivery file as Excel, which the library
  cannot parse, so that day is missing.

The flow is registered as the Prefect deployment `financeindia-silver-daily`
(weekdays 19:30 IST).

## Terms of use

NSE and BSE restrict automated collection and redistribution of their files.
Check their terms before running large backfills or using the data commercially.
