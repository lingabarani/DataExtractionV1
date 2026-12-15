# ADR 0002: On-premises Temporal orchestration

## Status

Proposed for architect review. The runtime and workflow contracts are not
approved by this ADR draft.

## Context

The selected hybrid design keeps processing and local AI on premises while
AWS serves approved data. Normal customer search must remain available when
on-premises processing is unavailable. A second workflow engine would split
durable job and replay authority.

## Selected decision

- Use one self-hosted Temporal orchestration plane for seven logical stages
  and cross-cutting freshness. The worker runtime has nine bounded pools for
  acquisition, browser, enrichment, resolution, contact, validation,
  publication, projection and freshness.
- Workflows remain deterministic and carry identifiers or artifact references
  instead of large raw payloads. Activities perform external I/O with explicit
  timeouts, safe retries, heartbeats for long work and bounded concurrency.
- AWS normal search reads approved projections. Missing or stale requests
  become durable PostgreSQL jobs claimed by on-premises workers; a network
  outage must not produce false completion. No public Temporal or database
  endpoint crosses the trust boundary.
- Version workflow code for replay compatibility. Do not add another workflow
  engine without architecture approval.

## Verification before activation

Qualify worker registration and dependency health, workflow replay/version
compatibility, interrupted activity recovery, duplicate delivery,
continue-as-new where needed, queue pressure and on-premises outage behavior.
The current local Compose health check establishes only dependency health.

## Approval still required

Architect approval of workflow/job/event contracts, task routing, secure
on-premises-to-AWS transport, namespace/retention and capacity policy.

## Basis

`DataExtraction_Final_Complete_Enterprise_Technical.docx`, sections 2–6,
worker-pool table and runtime/recovery phases; `AGENTS.md` Temporal rules.
