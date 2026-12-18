# Implementation

How each part is built.

## Research and analytics

- [Research layer](research-layer.md): envelope, factors, screening, notes
- [Backtesting](backtesting.md): point-in-time engine, costs, MLflow
- [Features](features.md)

## Orchestration and sources

- [Prefect orchestration](prefect-orchestration.md): deployments, schedules, agent
- [financeindia provider](financeindia-provider.md): bronze landing and silver loads
- [Index constituents](index-constituents.md)
- [Symbol master enrichment](symbol-master-enrichment.md)
- [Bulk and block deals](bulk-block-deals.md) and its
  [verification queries](bulk-block-deals-verification-queries.md)
- [Fundamentals ingestion](fundamentals-ingestion.md)

## Platform

- [ClickHouse](clickhouse.md) and the [schema fix record](schema-fix.md)
- [Polars parser](polars-parser.md) and
  [validator performance](validator-performance-optimization.md)
- [Prometheus metrics](prometheus-metrics.md)
- [Overview](overview.md)
