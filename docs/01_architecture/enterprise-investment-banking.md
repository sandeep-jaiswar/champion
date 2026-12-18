# Enterprise Investment-Banking Research Target

## Decision

Champion remains the authoritative system for market data, financial data,
calculations, lineage, and backtesting. Anthropic's financial-services
repository is integrated as the analyst workflow and skills layer. The two
systems communicate through a governed, read-only Champion research gateway.

Agents must never receive direct ClickHouse, Parquet, Redis, Kafka, Prefect,
MLflow, or filesystem access. They receive typed tools with bounded inputs,
source metadata, and lineage. This implementation is intentionally scoped to a
single local user; authentication, SSO, tenant isolation, and WAF are deferred.

## Target topology

```text
Banker UI
  -> Local Champion API (localhost)
  -> Research Workspace and Job API
  -> Research Orchestrator
  -> Claude Gateway
       -> Anthropic financial-services skills and agents
       -> external licensed MCP connectors (optional)
       -> Champion Research MCP/API (read-only)
  -> Review / Approval / Publication

Champion Research MCP/API
  -> query policy and entitlement checks
  -> typed repositories
  -> read-only analytical projections
  -> ClickHouse / Parquet / governed object storage

All components emit audit events, traces, cost metrics, and evidence lineage.
```

## Initial workflow scope

The first production pilot is a cited public-company research note:

1. Resolve an instrument and its point-in-time identity.
2. Retrieve governed price, financial, ownership, corporate-action, macro,
   and quality data.
3. Build a peer set and comparable-company outputs.
4. Have the agent draft an analyst note with citations and limitations.
5. Run deterministic validation and an independent review step.
6. Store a versioned draft and require human approval before export.

Next workflows are earnings review, model builder (DCF/LBO/three-statement),
pitch preparation, CIM/teaser analysis, buyer lists, and IC memos.

## Non-negotiable controls

- Read-only agent data access; no arbitrary SQL.
- Human approval before client delivery or publication.
- Every claim links to a source fragment, dataset snapshot, or model run.
- Every result carries `data_as_of`, source, schema version, quality status,
  and lineage identifiers.
- Local data stays on the workstation unless the user explicitly enables an
  external model or data connector.
- Confidential, MNPI, KYC, and public data should still be classified before
  sending anything to an external model or connector.
- Agent handoffs use typed events, never free-form text parsing.
- DCF/LBO/financial calculations are deterministic Champion services; Claude
  may populate, explain, and review them but is not the calculation authority.

## Delivery phases

### Phase 0 — Contract and controls

Freeze `research.v1`, add common envelopes, audit/provenance identifiers,
tenant/workspace context, and production configuration checks.

### Phase 1 — Read-only research gateway

Implement typed repositories and `/api/v2/research` over approved projections.
Add cursor pagination, query limits, freshness/quality metadata, and a
dedicated read-only ClickHouse identity.

### Phase 2 — MCP adapter and Market Researcher pilot

Expose the gateway through a separate `champion-research-mcp` service or an
internal MCP facade. Start with `resolve_instrument`, `get_price_history`,
`get_financials`, `get_peer_candidates`, `get_data_quality`, and `get_lineage`.

### Phase 3 — Workspace and valuation

Add PostgreSQL-backed workspaces, documents, model versions, scenarios,
approvals, comments, and immutable research snapshots. Add deterministic DCF,
LBO, comps, and three-statement calculation services.

### Phase 4 — Optional enterprise hardening

Add OIDC/SAML/SCIM, ABAC, DLP, secrets management, private networking,
centralized audit/SIEM, disaster recovery, load testing, red-team evaluation,
data licensing controls, and jurisdiction-specific compliance sign-off.

## Release gate

This local profile is suitable for personal research development, but is not a
multi-user enterprise deployment. Before sharing it with a team or processing
data across a network, add identity, tenant isolation, secret rotation,
authenticated routes, parameterized queries, evidence lineage,
human approval, backup/restore, and production deployment controls.
