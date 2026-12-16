# Anthropic Financial Services integration

This directory contains Champion's local configuration for a Market Researcher workflow inspired by Anthropic's `financial-services` reference repository.

Upstream reference: <https://github.com/anthropics/financial-services>

The local integration intentionally copies neither the upstream repository nor its provider-specific connectors. It preserves the useful workflow shape:

```text
sector or theme
  -> industry overview
  -> competitive landscape
  -> peer/comps analysis
  -> ideas shortlist
  -> cited research note
  -> human review
```

## Files

- [`market-researcher.yaml`](../../../config/anthropic/market-researcher.yaml) — local workflow profile and execution defaults.
- [`tool-allowlist.yaml`](../../../config/anthropic/tool-allowlist.yaml) — the only Champion tools the workflow may call.
- [`market-researcher-instructions.md`](../../../config/anthropic/market-researcher-instructions.md) — system/prompt instructions adapted for Champion data.

## Champion boundary

The profile assumes a local, single-user deployment. It calls the read-only Champion research gateway at `http://127.0.0.1:8000/api/v2/research` through a future MCP adapter or equivalent tool bridge. The agent must not connect directly to ClickHouse, Parquet, local credentials, or arbitrary URLs.

The workflow is a drafting assistant. It may retrieve data and prepare a research note, but it may not publish, distribute, execute trades, alter source data, or approve its own output.

## Required output contract

Every material claim and every numeric value must carry a citation. The final note must include:

- `data_as_of` for each data section;
- source and source reference for each material claim;
- `lineage_ref` for Champion-derived data;
- limitations and unresolved data-quality warnings;
- an explicit human-review status of `PENDING_REVIEW`.

Unsupported facts must be marked `[UNSOURCED]` and excluded from conclusions unless the reviewer accepts them.

## Suggested invocation

```text
Research the Indian listed [sector/theme] with the angle: [one-line angle].
Use the Champion Market Researcher profile. Universe: [scope].
As-of date: [date or latest available]. Output: research note draft.
```

This is local configuration only. It does not install or vendor Anthropic's upstream files.
