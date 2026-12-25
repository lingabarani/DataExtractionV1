# ADR 0011 — Controlled six-package transition

**Status:** Implemented in part; release acceptance pending
**Scope:** feature/lingabarani, base 3d0804ba2dc293f027076fa980884178900b4361
**Reference (read-only):** feature/roshan, b16c18a87bbcb2f18dbff7f7ecf0b366efa4384b

## Decision

Gradually consolidate domain behavior into core, database, agents, integrations,
services and workflows; keep the existing public import paths, queue names and
migration directory until their replacements are qualified. Do not duplicate an
implementation under both old and new paths. Keep application entry points under
their existing locations in this increment.

| Target owner | First working responsibility | Compatibility boundary |
|---|---|---|
| core | validated configuration policies, typed errors, structured/redacted logging | infrastructure config and logging APIs |
| database | transaction lifecycle, published search queries, fenced DLQ state | existing PostgreSQL schemas and migration ledger |
| agents | Stage 2 observed evidence policy | website intelligence activity and normalized enrichment inputs |
| integrations | configurable HTTP transport and SearXNG adapter | legacy infrastructure and discovery-service imports |
| services | published search use case | existing FastAPI routes |
| workflows | deterministic recovery outcome decisions | existing Temporal workflow/activity types |

This is not the final directory consolidation. Remaining legacy import paths,
overlapping service implementations, and inactive or active legacy dependencies
must be retired only after equivalence, replay, and operational evidence.

## Data and operational compatibility

Do not rewrite migrations 001–038. Migration 039 was reported in the laptop's
local history but is absent at the pinned remote revision; reconcile it before
applying new forward-only migrations 040 and 041. No DB migration is authorized
by this ADR. Do not assign legacy/default rows to a customer tenant or certify
them during a cleanup. Search must be scoped by authenticated workspace and a
published version in the existing publication ledger. Legacy unqualified rows
remain in place but are not returned by the new search contract.

New DLQ executions select a versioned workflow path with an ownership lease and
explicit outcome; existing histories retain the legacy command path. Quarantine
is not resolution. Full source reruns are not proof that a specific original
record recovered. Keep legacy operations compatible until active histories are
drained or replay-tested and the exact-record recovery handlers are qualified.

## Release gates

Run new and historical migrations on a throwaway restored copy, compare row
counts and checksums, validate role grants, cross-tenant search and claim
concurrency, transition the actual Stage 1–7 production workflow and replay
recorded histories, then certify frontends with real browser/API results. A
successful unit suite or static Next.js build is not production acceptance.
