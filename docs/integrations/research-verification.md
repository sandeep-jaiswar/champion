# Local Research Integration Verification

## Scope

This checklist verifies the currently implemented Champion research slice for
the single-user local profile. It covers the discovery endpoint, the
transport-neutral MCP dispatcher, and the read-only repository boundary. A
network MCP transport and REST data routes are not yet wired into the API.

## Verification command

From `D:\champion`:

```powershell
pytest tests/integration/research -q
```

## Current checklist

| Area | Verification | Status |
| --- | --- | --- |
| API contract | Discovery response uses `research.v1`, UUID request ID, common envelope, and publication-review flag | PASS |
| MCP safety boundary | Advertised tools are an explicit read-only allowlist; no write or execution tools are advertised | PASS |
| Arbitrary SQL | Discovery router has no SQL text or execution path | PASS |
| Bounded inputs | Discovery route accepts no path or query parameters; negative result counts and unknown contract fields are rejected | PASS |
| Localhost mode | Default API host is `127.0.0.1` | PASS |
| Single-user behavior | Research discovery route has no authentication dependency | PASS |
| Research data tools | Core ClickHouse repository implementations exist; REST wiring remains absent | PARTIAL |
| MCP dispatcher | Strict schemas, allowlisted names, unknown-field rejection, row/date bounds, and structured errors | PASS |
| MCP transport | Network/stdio transport and end-to-end API wiring | BLOCKED — dispatcher is transport-neutral |
| Query policy | Date-range, row-count, field, and table/value restrictions | PASS |

## Safety expectations for the next slice

When data tools are added, extend this directory with tests that verify:

- strict request models reject unknown fields;
- date ranges and row limits have hard upper bounds;
- identifiers are resolved through an allowlist rather than interpolated into SQL;
- no tool accepts raw SQL, table names, or arbitrary expressions;
- every result includes lineage, freshness, and quality metadata;
- MCP failures are bounded by timeouts and return structured errors;
- write, publication, ingestion, trading, and model-mutation operations are not
  exposed to the local research tool boundary.

## Interpretation

`PASS` means the behavior is covered by an automated test in
`tests/integration/research/`. `BLOCKED` means the required application
surface does not exist yet; it is a delivery gap, not a successful control.
