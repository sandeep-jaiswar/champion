# Architecture

Champion is a raw-first data platform with a governed research layer on top.

```text
exchange files -> raw / bronze (immutable) -> normalized -> ClickHouse
                                                  |
                 features, factors, adjustment ---+--> research layer (REST, MCP, CLI) -> backtests (MLflow)
Prefect flows (cron + agent) drive every step.
```

## Documents

- [Vision and principles](vision_and_principles.md)
- [System overview](system-overview.md)
- [Data flow](data_flow.md) and [storage strategy](storage_strategy.md)
- [Data platform (detailed)](data_platform_detailed.md)
- [Domain boundaries](domain_boundaries.md)
- [Polyglot architecture](polyglot_architecture.md) and [compute strategy](compute_strategy.md)
- [Feature store](feature_store.md)
- [Observability](observability.md)
- [Security](security.md) and [security and governance](security_and_governance.md)
- [Kafka topics](kafka-topics.md)
- [Quarterly financials ingest](quarterly_financials_ingest.md)
- [Enterprise investment-banking mapping](enterprise-investment-banking.md)

See also the repository-wide [ARCHITECTURE.md](../ARCHITECTURE.md).
