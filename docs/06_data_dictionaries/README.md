# Data dictionaries

The source of truth for fields and types is the schema files and DDL, so they cannot drift
from a copy kept here:

- ClickHouse tables: `warehouse/clickhouse/` (DDL) and
  `src/champion/orchestration/flows/{research_data_flow,financeindia_flow}.py` for the
  research and `financeindia` tables
- Avro and Parquet schemas: [schemas/](../../schemas/README.md), with
  [market data](../../schemas/market-data/README.md),
  [reference data](../../schemas/reference-data/README.md) and
  [Parquet](../../schemas/parquet/README.md)
- Live column lists: `DESCRIBE TABLE <name>` in ClickHouse
