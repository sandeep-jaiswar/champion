# ADR 001: `bt` with MLflow for backtests

**Status**: accepted

**Context.** We need point-in-time factor backtests with Indian costs, tracked in MLflow,
running inside the existing Python 3.12 environment.

**Options.** QuantConnect LEAN (heavy, .NET, container-based). vectorbt (its install would
have forced pandas 3.x and numpy 2.5 in this environment). NautilusTrader (would have bumped
pyarrow from 17 to 26). `bt` (MIT) installed with no change to numpy, pandas, polars, pyarrow
or mlflow.

**Decision.** `bt` for the portfolio engine, our own cost model and factor panel, MLflow for
tracking. The C++ engine in `native/` stays for the desktop app.

**Consequences.** Daily bars and monthly-style rebalancing only; no intraday or order-book
simulation. Parity between `bt` and the C++ engine has not been tested.
