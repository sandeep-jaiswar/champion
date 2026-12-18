# ADR 003: bronze first, then silver, for `financeindia`

**Status**: accepted

**Context.** `financeindia` scrapes public NSE and BSE files whose terms restrict automated
collection, and the exchange can throttle or change formats at any time.

**Decision.** Land every file byte for byte in bronze (`raw.bin`, `_meta.json`, an all-string
`parsed.parquet`) and never rewrite it. A separate silver flow parses bronze into typed
ClickHouse tables, checks what is already stored, and paces requests (1.5 s apart, back-off
on throttling, stop when still throttled). The trading calendar comes from our own price
table so holidays cost no requests.

**Consequences.** A parser change can be replayed from bronze without re-fetching. Files the
library cannot parse (the 2022-08-08 delivery file is Excel) stay as gaps. `financeindia`
0.5.0 is built from its git tag because PyPI only has 0.2.2.
