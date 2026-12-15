# ADR 0001: Modular target monorepo

## Status

Proposed for architect review. This records the selected V2 target; it does
not supersede the accepted current-repository baseline until approved.

## Context

The repository has working legacy `packages/` components and a V2 target
skeleton. Existing behavior cannot establish target ownership. The selected
handbook requires dependency direction and replacement only after a tested
target slice and reviewed migration/removal decision.

## Selected decision

- `apps/customer-portal` and `apps/admin-portal` own separate static-compatible
  Next.js interfaces. `apps/api` owns serving, identity/authorization and job
  submission. `apps/publication-adapter` applies approved AWS commits; it has
  no business approval authority.
- `services/` own discovery, enrichment, entity resolution, protected contact
  intelligence, validation, master data, search serving and freshness, each
  through a public interface.
- `orchestration/temporal` owns deterministic workflows, activities, schedules
  and replay routing. External I/O runs in activities or services. `workers/`
  owns one runtime with nine separately bounded pool profiles.
- `packages/` owns shared core, infrastructure, data processing, governance,
  AI, browser and observability. `contracts/` owns versioned handoffs; `data/`
  owns migrations and reference definitions, not runtime data or credentials.
- Apps and orchestration invoke service interfaces. Services depend on shared
  packages and contracts. Shared core imports neither legacy code nor
  infrastructure. Business logic does not depend on deployment paths.

## Migration and verification

Keep legacy compatibility paths until an equivalent target slice passes
contract, integration and rollback tests. Record the mapping and review each
retirement separately. Static import checks under `tests/architecture/` are
useful guards but do not prove runtime isolation.

## Approval still required

Architect acceptance of module ownership, dependency exceptions and the
legacy retirement sequence; named owner/reviewer assignment for each change.

## Basis

`DataExtraction_Final_Complete_Enterprise_Technical.docx`, sections 2–4,
decision D-08 and repository-boundary table; `AGENTS.md` change-scope rules.
