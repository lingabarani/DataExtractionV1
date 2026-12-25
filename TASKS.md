# Development Tasks

## Purpose

Shared lightweight task board for two developers.

This file is not a replacement for the team's ticket system. It provides repository-local visibility so both developers and AI agents know who owns current work.

## Status Values

```text
Backlog
Ready
In Progress
Blocked
Review
Done
```

## Active Tasks

| ID | Task | Owner | Reviewer | Status | Branch | Architecture Review |
|---|---|---|---|---|---|---|
| P1-STAGE1-CONSOLIDATION-03 | Consolidate Stage 1 planning, source execution, ingestion and checkpoints | Lingabarani (AI-assisted) | Pending review | Review | feature/lingabarani | Compatibility exports retained; scoped OSM isolation and live-source release gates pending |
| P3-NORM-01 | Add conservative Stage 3 normalization signals and regression tests | AI-assisted; human owner pending | Pending assignment | Review | feature/data | No identity or merge policy change; review pending |
| P3-BLOCK-01 | Add bounded scope-aware Stage 3 candidate selection and explicit deferral | AI-assisted; human owner pending | Pending assignment | Review | feature/data | Indexed repository and matching rules pending |
| P3-MATCH-01 | Classify registration equality and conflicts without merge authority | AI-assisted; human owner pending | Pending assignment | Review | feature/data | Evidence validation and merge policy pending |
| P3-GUARD-01 | Block known cluster-wide cannot-link and hierarchy contradictions | AI-assisted; human owner pending | Pending assignment | Review | feature/data | Complete constraint loading and version fencing pending |
| P0-WORKER-02 | Separate target worker configuration validation from Temporal readiness | AI-assisted; human owner pending | Pending assignment | Review | feature/data | Actual worker registrations and dependency probes pending |
| P0-STORAGE-02 | Bound and make local evidence staging immutable by key | AI-assisted; human owner pending | Pending assignment | Review | feature/data | Durable S3/DuckLake publication and policy review pending |
| P1-EVIDENCE-01 | Stage local evidence with V1 manifest and checksum verification | AI-assisted; human owner pending | Pending assignment | Review | feature/data | Durable artifact repository and rights approval pending |
| P5-VALIDATION-01 | Evaluate pinned Stage 5 field hard gates independently of contacts | AI-assisted; human owner pending | Pending assignment | Review | feature/data | Durable approval/outbox and reference verification pending |
| P5-EVIDENCE-02 | Require locally verified evidence references for Stage 5 and gate contacts | AI-assisted; human owner pending | Pending assignment | Review | feature/data | Production storage, rights and contact approvals pending |
| P5-VALIDATION-03 | Connect local staged evidence verification to Stage 5 hard-gate evaluation | AI-assisted; human owner pending | Pending assignment | Review | feature/data | Durable decision/outbox and current-authority checks pending |
| P2-ENRICH-01 | Extract bounded evidence-backed JSON-LD organization candidates from local staged artifacts | AI-assisted; human owner pending | Pending assignment | Review | feature/data | Source-policy enforcement, domain corroboration and Stage 2 claim persistence pending |
| P3-HANDOFF-01 | Prepare Stage 2 evidence claims as bounded Stage 3 lookup keys without identity promotion | AI-assisted; human owner pending | Pending assignment | Review | feature/data | Indexed repository, official-domain corroboration, identity registry and merge approval pending |
| P2-PROVENANCE-02 | Pin source/policy and artifact hashes through Stage 2 candidate and Stage 3 lookup handoff | AI-assisted; human owner pending | Pending assignment | Review | feature/data | Durable claim ID/version and approved source authority remain pending |
| P2-ENRICH-03 | Return explicit Stage 2 extraction outcomes and withhold candidates on malformed evidence | AI-assisted; human owner pending | Pending assignment | Review | feature/data | Durable retry/quarantine workflow and model failure handling pending |
| P2-TAXONOMY-01 | Validate candidate taxonomy release hierarchy and alias structure | AI-assisted; human owner pending | Pending assignment | Review | feature/data | Governed activation, compatibility, rollback and persistence pending |
| P2-DOMAIN-01 | Assess bounded domain association evidence and preserve conflicts without official-domain promotion | AI-assisted; human owner pending | Pending assignment | Review | feature/data | Source authority, signal trust and promotion policy pending |
| P2-DOMAIN-02 | Retain bounded source-linked paths for domain association signals | AI-assisted; human owner pending | Pending assignment | Review | feature/data | Durable evidence and authority verification pending |
| P2-PROVENANCE-03 | Require staged artifact ID to match Stage 2 observation ID before extraction | AI-assisted; human owner pending | Pending assignment | Review | feature/data | Durable observation registry and current source authority pending |
| P7-PROJECTION-01 | Classify committed-event projection references before a future transactional inbox | AI-assisted; human owner pending | Pending assignment | Review | feature/data | Approved physical schema, receipt verification, transactional inbox and rebuild pending |
| P0-OBS-01 | Emit constrained structured Stage 2 operational events without raw source data | AI-assisted; human owner pending | Pending assignment | Review | feature/data | Collector, alerts, retention and incident owner wiring pending |
| P0-GATES-01 | Record V2 implementation evidence and named decision gates before durable schema work | AI-assisted; human owner pending | Pending assignment | Review | feature/data | Architect/data/source/privacy/security/production signoffs pending |
| P0-ARCH-02 | Enforce target service public-interface imports and core dependency direction | AI-assisted; human owner pending | Pending assignment | Review | feature/data | Target ADR approval and legacy wrapper retirement pending |
| P0-ARCH-03 | Reject direct I/O and nondeterministic imports in target Temporal workflows | AI-assisted; human owner pending | Pending assignment | Review | feature/data | Runtime workflow implementation and replay compatibility tests pending |
| P0-READY-03 | Probe local PostgreSQL SQL access after healthy Compose state | AI-assisted; human owner pending | Pending assignment | Review | feature/data | Target migrations, Temporal worker execution and failover probes pending |
| P0-ADR-01 | Draft five selected target ADRs with explicit unresolved approval gates | AI-assisted; human owner pending | Pending assignment | Review | feature/data | Architect/data/security review and acceptance pending |
| P2-FRESH-02 | Classify target field freshness and preserve successful proof after failed checks | AI-assisted; human owner pending | Pending assignment | Review | feature/data | Durable state, source rights, leases, scheduling and S6/S7 effects pending |
| P0-CONTRACT-03 | Define candidate Stage 5 validation handoff with version and approval fences | AI-assisted; human owner pending | Pending assignment | Review | feature/data | Data/integration/architect schema approval pending |
| P0-PUB-02 | Add pure Stage 6 approval preflight for scope, expiry, version, and suppression fences | AI-assisted; human owner pending | Pending assignment | Review | feature/data | Atomic publication commit and contract/architect approval pending |
| P0-PUB-04 | Reject future/inverted Stage 5 approval times and malformed Stage 6 preflight fences | AI-assisted; human owner pending | Pending assignment | Review | feature/data | Durable approval source and atomic commit recheck pending |
| P0-PUB-03 | Classify Stage 6 receipt/catalog/projection recovery evidence without side effects | AI-assisted; human owner pending | Pending assignment | Review | feature/data | Commit protocol and recovery actions require contract freeze and architect approval |
| P0-CONTRACT-02 | Require policy and matching scope in V2 event envelope | AI-assisted; human owner pending | Pending assignment | Review | feature/data | Contract version approval pending |
| P1-SOURCE-01 | Add default-deny source policy decision for collection planning | AI-assisted; human owner pending | Pending assignment | Review | feature/data | Source rights approval pending |
| P1-SOURCE-02 | Evaluate source expiry at dispatch time to prevent backdated approval bypass | AI-assisted; human owner pending | Pending assignment | Review | feature/data | Trusted runtime clock and current source registry pending |
| P0-DB-03 | Bound target PostgreSQL pool acquisition and recover failed unit-of-work setup | AI-assisted; human owner pending | Pending assignment | Review | feature/data | Existing PostgreSQL boundary; review pending |
| P0-TARGET-CORE-01 | Implement target shared typed configuration and independent CI | AI-assisted; human owner pending | Pending assignment | Review | feature/data | Pending |
| P0-AUTH-02 | Require JWT claims and preserve authenticated workspace during refresh | AI-assisted; human owner pending | Pending assignment | Review | feature/data | Pending |
| P0-MIG-02 | Serialize central PostgreSQL migrations and guarantee session cleanup | AI-assisted; human owner pending | Pending assignment | Review | feature/data | Pending |
| P2-FRESH-01 | Prevent unverified or future-dated fields receiving freshness credit | AI-assisted; human owner pending | Pending assignment | Review | feature/data | Pending |
| P5-CI-01 | Execute V2 contract and PostgreSQL regression suite independently of legacy bootstrap | AI-assisted; human owner pending | Pending assignment | Review | feature/data | Pending |
| P3-API-01 | Register local V2 API behind explicit non-production flag and enforce request contracts | AI-assisted; human owner pending | Pending assignment | Review | feature/data | Pending |
| P0-OSM-01 | Append-only OSM checkpoint schema compatibility and required V2 bootstrap | AI-assisted; human owner pending | Pending assignment | Review | feature/data | Pending |
| P4-AUTH-01 | Reject invalid supplied tokens and non-boolean administrator claims | AI-assisted; human owner pending | Pending assignment | Review | feature/data | Pending |
| P1-VAL-01 | Separate company eligibility from invalid optional contact and reject malformed web identifiers | AI-assisted; human owner pending | Pending assignment | Review | feature/data | Pending |
| P2-PUB-01 | Fix relational publication version fence and literal search; add PostgreSQL integration tests | AI-assisted; human owner pending | Pending assignment | Review | feature/data | Pending |
| P0-MIG-01 | Migration integrity preflight and regression tests | Unassigned developer (AI-assisted implementation) | Pending assignment | Review | feature/data | Pending |

## Ownership Rules

- One primary owner per task.
- One peer reviewer.
- Do not edit the same high-conflict module simultaneously without coordination.
- Migration changes must coordinate sequence/numbering.
- Central orchestration changes must be announced here.

## AI Usage

Before an AI agent begins work, provide:

```text
Task ID:
Owner:
Allowed scope:
Acceptance criteria:
Relevant docs:
```

## Blocking Issues

| Issue | Owner | Dependency | Next Action |
|---|---|---|---|
| - | - | - | - |

## Recently Completed

Move completed entries here only if useful for short-term coordination. Long-term history belongs in Git and the ticket system.
