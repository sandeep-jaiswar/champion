# Backtesting

`champion research backtest` tests a factor screen **point in time**: on each rebalance
date it sees only the information that was available that day, and then trades. It is built
on [`bt`](https://github.com/pmorissette/bt) (MIT) and logs every run to MLflow. The C++
engine in `native/` stays for the desktop app and is not used here.

```bash
champion research backtest --style blend --top-n 20 --start 2017-01-01
champion research backtest --style momentum --every-months 3 --above-sma-200
champion research backtest --style value --no-cache      # rebuild factor history
```

## Method

- **Signal**: month-end (or every N months) factor snapshots rebuilt from the data as it
  stood then, including the filing-date rule for fundamentals.
- **Portfolio**: top N by the chosen score, equal weight.
- **Fills**: the next trading day's close.
- **Costs** (`backtest/costs.py`, Indian delivery trades): STT 0.1% on both sides,
  exchange transaction charge, SEBI fee, stamp duty 0.015% on buys, GST 18% on charges, a
  per-sell depository charge and 5 bps slippage.
- **Benchmarks**: an equal-weight portfolio of the eligible universe, and a distribution of
  random N-stock portfolios drawn from the same names (the share of them the strategy beats
  is reported).
- **Prices**: split-adjusted closes (see [research layer](research-layer.md)); returns
  exclude dividends.

## Tracking

`backtest/tracking.py` logs parameters, metrics, the yearly table and cost assumptions to
the MLflow experiment `champion-factor-backtests`, using the local server on port 5000
when it is healthy and a file store under `mlruns/` otherwise.

## Factor-history cache

Historical snapshots are cached in `data/research/cache/` keyed by a hash of the code. The
key does **not** include fundamentals, so run with `--no-cache` after loading new filings.

## Results (2017-01 to 2026-12, top 20, monthly, net of costs)

| Style | CAGR | Sharpe | Max drawdown | Beats random 20-stock portfolios | Turnover per rebalance |
| --- | --- | --- | --- | --- | --- |
| Momentum | 25.4% | 0.83 | -51.6% | 99.5% | 68.7% |
| Blend | 21.6% | 0.70 | -34.6% | 93.8% | 42.8% |
| Value | 20.0% | 0.66 | -32.5% | 88.5% | 34.6% |
| Quality | 20.1% | 0.65 | -58.6% | 96.8% | 33.0% |

Treat these as indicative:

- They are not clean out of sample. The value factor was fixed after seeing in-sample
  results. A train/test split (tune 2017 to 2021, test 2022 to 2026) has not been run.
- Momentum pays the most in costs (about 3.4% a year).
- Delisted names are only partly covered, so some survivorship bias remains.

## Tests

```bash
pytest tests/unit/test_backtest_*.py -q
```
