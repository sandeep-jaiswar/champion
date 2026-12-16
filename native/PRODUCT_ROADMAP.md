# Champion Native Product Direction

Champion is evolving from a ClickHouse data viewer into a trustworthy,
research-first backtesting workspace for Indian equities. The product loop is:

```text
Find instrument -> inspect chart -> form hypothesis -> backtest -> inspect risk
-> save and reproduce the experiment
```

## Now: instrument research workspace

- Chart-first navigation with Chart, Strategy Tester, Trades, and Research tabs.
- Search/load controls, daily date ranges, watchlist, and secondary diagnostics.
- Clear loading, no-data, maintenance, and error states.
- Keep diagnostics as a data-quality drawer, not a primary destination.

## Next: trustworthy single-strategy backtesting

- Use the standalone backtest engine, never UI-specific calculations.
- Evaluate signals at bar close and fill at the next session open.
- Show actual mark-to-market equity, drawdown, trades, fees, slippage, exposure,
  win rate, and risk metrics.
- Persist the strategy, data range, execution assumptions, and result metadata.
- Add explicit adjustment, calendar, symbol-identity, and data-quality policies.

## Later: differentiated Indian-market experiments

- Exchange-aware instruments and saved workspaces.
- Corporate-action explanations, fundamentals, sectors, and bulk/block deals.
- Saved/versioned experiments and side-by-side strategy comparisons.
- In-sample/out-of-sample evaluation and parameter sensitivity.
- Alerts and forward testing only after the backtest engine is trusted.

## Deliberately deferred

Broker execution, social feeds, a full scripting marketplace, global-market
coverage, dozens of indicators, mobile clients, and AI trade recommendations.
Champion should win on explainable Indian-market data and reproducibility before
expanding into TradingView-scale breadth.
