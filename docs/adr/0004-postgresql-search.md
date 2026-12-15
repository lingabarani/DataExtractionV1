# ADR 0004: PostgreSQL-native approved search

## Status

Proposed for architect, data and security review. Projection schema and
authorization contracts remain open.

## Context

The selected target serves customer queries from approved AWS projections
without synchronously calling on-premises processing. Projection state is
derived and rebuildable, not publication authority. An older OpenSearch path
does not establish the V2 target search design.

## Selected decision

- Use standard RDS PostgreSQL FTS, `pg_trgm` and GIN for approved text fields;
  B-tree indexes for exact scope/filter/order paths. PostGIS is conditional
  on an approved spatial requirement. No independent search engine is in the
  selected target.
- Consume only confirmed publication events or an authorized snapshot rebuild.
  Use scoped canonical IDs, monotonic master versions and transactional inbox
  fences. Reject older events, reconcile gaps, and deny tombstoned records.
- Use parameterized allowlisted filters, bounded query time and page size,
  keyset cursors tied to scope/query/order/version, and stable canonical-ID
  tie breaking. Do not search protected contacts fuzzily.
- Enforce role, tenant, source rights, field entitlement and policy epoch in
  query and output. On policy-critical lag or uncertain suppression, fail
  closed. Show permitted freshness/unknown status without exposing internal
  confidence, raw evidence or restricted aggregates.

## Verification before activation

Test tenant and field isolation, malformed cursor and stale version, event
duplication/out-of-order delivery, tombstone propagation, rebuild/catch-up,
relevance and load against the approved physical schema.

## Approval still required

Projection tables/indexes, language and ranking policy, cursor serialization,
RLS/role model, facet/count disclosure and capacity targets.

## Basis

`DataExtraction_Final_Complete_Enterprise_Technical.docx`, decision D-04,
sections 16–17 and search capability table.
