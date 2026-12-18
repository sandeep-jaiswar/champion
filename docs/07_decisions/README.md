# Decisions

Short records of choices that are not obvious from the code.

| ADR | Decision |
| --- | --- |
| [001](adr-001-backtest-engine-bt.md) | Use `bt` with MLflow for backtests, not LEAN or vectorbt |
| [002](adr-002-skip-existing-loads.md) | Every load skips data that is already stored |
| [003](adr-003-bronze-then-silver-financeindia.md) | Land `financeindia` files in bronze, then load typed silver tables |

The ClickHouse sort-key fix is recorded in
[../02_implementation/schema-fix.md](../02_implementation/schema-fix.md).
