# ADR 002: Every load skips data that is already stored

**Status**: accepted

**Context.** Several ClickHouse tables are `ReplacingMergeTree` with `ingest_time` in the
sort key, so re-inserting the same row creates a second row instead of replacing it.
Earlier re-runs doubled `macro_indicators` (7,860 rows for 3,945 distinct) and inflated
`shareholding_pattern`.

**Decision.** A load first reads what is stored (dates, filing keys or symbols) and requests
and inserts only the rest. New tables key on the natural key without `ingest_time`, so a
repeat collapses on merge. Reads that must be exact use `FINAL` or `argMax`.

**Consequences.** Re-runs are cheap and safe. A record that was stored incomplete (a filing
with no revenue or profit) is skipped unless retried deliberately.
