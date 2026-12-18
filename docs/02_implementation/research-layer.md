# Research layer

A governed, read-only layer over ClickHouse for finding and checking investment ideas.
It is a research aid, not investment advice. Every response uses the `research.v1`
envelope: data, warnings, lineage (source tables and data-as-of dates) and a
`requires_publication_review` flag. There is no arbitrary SQL, every query is
parameterised and bounded, and table and column names come from allowlists.

## Layers

```text
CLI / REST (/api/v1/research) / MCP server (stdio)
        -> ResearchService          champion.research.service
        -> ClickHouseResearchRepository   champion.research.repositories.clickhouse
        -> ClickHouse tables
```

| Piece | Location |
| --- | --- |
| Contracts (`ResearchEnvelope`, record types, `ResearchService` protocol) | `research/contracts.py` |
| Service and repository | `research/service.py`, `research/repositories/clickhouse.py` |
| REST router | `api/routers/research.py` |
| MCP tools, dispatcher and stdio server | `research/mcp/` |
| Cited note builder | `research/note.py` |
| Factors and split adjustment | `research/factors.py`, `research/adjustments.py` |

## Data the layer reads

| Table | Content | Loaded by |
| --- | --- | --- |
| `normalized_equity_ohlc` | Raw (unadjusted) daily prices | `champion etl ohlc` |
| `features_equity_indicators` | SMA/EMA/RSI on **split-adjusted** closes | `features_indicators_flow` |
| `quarterly_financials` | Filed quarterly results with `filing_date` | `champion etl quarterly-financials` |
| `shareholding_pattern` | Promoter holding (other holders are not populated) | `champion etl shareholding` |
| `corporate_actions`, `bulk_block_deals` | Actions and large deals | their ETL flows |
| `index_constituent`, `instrument_profile` | Index membership, one row per symbol with sector | `champion etl research-data` |
| `factor_snapshot` | One row per symbol per as-of date with scores | `factors_flow` |
| `delivery_daily`, `index_valuation_daily`, `surveillance_daily`, `fii_dii_daily`, `nse_security_profile` | `financeindia` silver tables | `champion etl financeindia-load` |

`ReplacingMergeTree` tables whose sort key includes `ingest_time` do not replace on
re-insert, so reads use `FINAL` or `argMax`.

## Price adjustment

Stored prices are raw. `research/adjustments.py` derives split and bonus factors from
`corporate_actions` and **validates each one against the ex-date price move**; a factor
that does not match the actual move is rejected. On the current data 633 of 727 events
were applied. Indicators and returns use adjusted closes. Demergers and mergers are not
adjusted, and returns exclude dividends.

## Factors

`factor_snapshot` is built by `factors_flow` (one date at a time, skipped if already
present unless `force=True`). Scores are percentile ranks from 0 to 100 within the
universe.

- **Universe**: ISIN starting `INE`, enough liquidity (20-day average traded value of at
  least 1 crore), and a usable latest price.
- **Point in time**: a filing becomes visible on its `filing_date`, never its period end.
- **Statements**: consolidated is preferred; standalone is used only when consolidated has
  no four contiguous quarters but standalone does.
- **Valuation**: trailing P/E needs four contiguous quarters (80 to 100 days apart).
  Multiples are withheld when the share count implied by profit and EPS disagrees with
  paid-up capital and face value. Loss-makers keep a negative earnings yield, and the
  value score needs both earnings yield and P/B.
- **Scores**: quality, value, momentum, ownership, and `blend_score` with weights
  quality 0.4, value 0.3, momentum 0.3.

## Screening

```bash
champion research screen --style fundamental --min-market-cap-cr 5000 --max-pe 25
curl "http://127.0.0.1:8000/api/v1/research/screen?style=momentum&above_sma_200=true&limit=20"
```

Styles: `blend`, `quality`, `value`, `momentum`, `fundamental`. Filters: `sector`,
`min_market_cap_cr`, `max_market_cap_cr`, `min_pe`, `max_pe`, `min_roe`,
`min_revenue_yoy`, `min_profit_yoy`, `min_quality`, `min_value`, `min_momentum`,
`min_ret_6m`, `above_sma_200`, `include_suspect_prices`. Names with a one-day move above
50% are excluded unless `include_suspect_prices` is set. Unknown styles or filters return
HTTP 422 (REST) or `invalid_arguments` (MCP).

## Research note

`champion research note <query>` writes a Markdown note and a JSON evidence pack to
`data/research/notes/`. Every figure carries an evidence id and its lineage, and limits
(stale macro series, missing quarters, promoter-only ownership) are listed explicitly.
Notes are drafts and need human review before use.

## Verification

```bash
pytest tests/unit/test_research_*.py tests/integration/research -q
```

See also [research verification](../integrations/research-verification.md).
