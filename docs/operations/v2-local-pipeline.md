# Enterprise V2 — Local Pipeline Foundation

## Status

This PR provides an initial **local vertical slice**, not a fully implemented
or production-ready DataExtraction enterprise platform.

### Implemented in this branch

- Immutable, versioned observation/result contracts in `packages/enterprise_v2/models.py`.
- Deterministic normalization, provisional company fingerprinting,
  preliminary email syntax validation, freshness checks and publication
  gate in `packages/enterprise_v2/stages.py`.
- PostgreSQL observation ledger, quarantined records, master-data upsert,
  and tenant-filtered search in `packages/enterprise_v2/repository.py`.
- Protected API router in `packages/enterprise_v2/api.py`.
- PostgreSQL migration `024_v2_observation_master_search.sql`.
- Basic regression tests in `tests/unit/test_enterprise_v2_pipeline.py`.

### Not implemented by this change

- Source acquisition, live crawling, SearXNG connectors, source policy/rate limits.
- LLM extraction, enterprise taxonomy/ontology and source evidence evaluation.
- Probabilistic company matching and canonical entity clustering.
- SMTP deliverability or identity-verified contact intelligence.
- Strong identity provider, tenant registration, user roles, authorization policy.
- Temporal execution, durable workers, retries, replay and scheduling.
- DuckDB/DuckLake + S3 publication manifests, outbox and reconciliation.
- Scalable full-text search relevance, API pagination beyond a bounded sample,
  customer/admin frontend and full AWS/on-prem deployment.
- Security penetration testing, recovery/load testing or a verified local deployment.

## Running isolated core tests

```bash
python -m pytest \
  tests/unit/test_enterprise_v2_pipeline.py \
  tests/unit/test_enterprise_v2_repository.py \
  -q
```

Use Python 3.12 and install the repository's existing dependencies.

The local policy defaults are `V2_MAX_AGE_DAYS=90`,
`V2_MAX_FUTURE_SKEW_SECONDS=300`, `V2_MIN_CONFIDENCE=0.8`, and
`V2_REQUIRE_EVIDENCE_URL=true`. Invalid values fail closed. Future-dated
observations are ineligible regardless of the diagnostic clock-skew allowance.

## Database provisioning

Migration 024 assumes PostgreSQL and creates the `enterprise_v2` schema,
tables and a `pg_trgm` index. Extension installation needs database privileges.

Test the complete migration chain on a **disposable** PostgreSQL instance.
Never run migrations 001–024 directly on production without backup and
compatibility review.

## Target foundation bootstrap

The target Stage 1 source policy decision requires a caller-supplied,
timezone-aware dispatch timestamp. Approval expiry is evaluated at dispatch,
not at the request's potentially backdated timestamp; future-dated requests
are denied. This pure decision does not start collection. The caller must
obtain the clock and current policy from trusted runtime boundaries after
source-owner approval.

The target foundation Compose file is `deployments/local/compose.yaml`. It
starts only the approved local foundation dependencies: PostgreSQL and
self-hosted Temporal. The optional `object-store` profile provides temporary
S3-compatible staging; it is not the durable production master.
Temporal mounts the checked-in development dynamic configuration read-only.
If host port 5433 is already in use, set `DEX_LOCAL_POSTGRES_PORT` to an unused
port before starting Compose; the internal PostgreSQL port remains 5432.

Provide local-only values through an untracked environment file or the shell,
then validate the worker registry without starting external activities:

`DEX_LOCAL_POSTGRES_DB`, `DEX_LOCAL_POSTGRES_USER`, and
`DEX_LOCAL_POSTGRES_PASSWORD` are required for the base Compose stack. Supply
`DEX_LOCAL_OBJECT_STORE_ACCESS_KEY` and `DEX_LOCAL_OBJECT_STORE_SECRET_KEY`
only when enabling the optional `object-store` profile. Choose distinct local
credentials; `.env.example` documents legacy settings and is not a ready-to-run
target environment file. Do not commit `.env.local`.

The target worker configuration additionally requires the `DEX_` variables
listed in `docs/adr/0008-shared-package-boundaries.md`. Set those in the
process environment before running the worker configuration command; Compose's
`--env-file` does not export variables to that Python process.

```bash
docker compose --env-file .env.local -f deployments/local/compose.yaml up -d
PYTHONPATH=packages/core/src:packages/infrastructure/src:workers/src:. \
  python -m dataextraction_workers.main \
  --configuration-dir configuration \
  --pool-config configuration/worker-pools/defaults.yaml
```

On PowerShell, set the equivalent process-local variable before running the
command:

```powershell
$env:PYTHONPATH = "packages/core/src;packages/infrastructure/src;workers/src;."
python -m dataextraction_workers.main `
  --configuration-dir configuration `
  --pool-config configuration/worker-pools/defaults.yaml
```

The worker configuration CLI fails closed unless all nine target pools are
configured with unique queues and bounded concurrency. It exits successfully
only for configuration validation and reports zero registered pools and
`worker_ready=false`. It does not start a Temporal worker or claim activity
readiness. Real workflow/activity registration and dependency probes remain
required before a worker process can report ready.

Run the repository-local acceptance gate from the project root:

```powershell
python scripts/validation/validate_local_ready.py --env-file .env.local
```

The gate runs deterministic configuration, contract, architecture, worker, and
Compose-definition checks. It uses a workspace-local temporary directory for
pytest, then checks Docker engine access, Compose configuration, and running,
healthy PostgreSQL and Temporal services, then runs a read-only PostgreSQL
`SELECT 1` inside the Compose container. A passing gate verifies this local
foundation only; it does not verify migrations, worker execution, storage
publication, tenant isolation, or P0 release acceptance.

The local artifact adapter is temporary staging only. Callers set an explicit
maximum artifact size. Writes are atomic and immutable by key: an exact replay
is accepted, while conflicting bytes are rejected. Reads are bounded and
unsafe paths are rejected. This does not constitute a durable S3/DuckLake
commit or an approved retention policy.

The local evidence repository stages bytes under opaque scope/artifact keys,
returns a V1 evidence manifest with checksum and local object version, and
verifies size and checksum before a read. Its rights and retention labels are
caller-supplied metadata, not approval evidence. It does not acknowledge a
source checkpoint, authorize collection, or publish a master snapshot.

## Explicit safety boundary

The V2 API router is registered only when `ENABLE_LOCAL_V2_API=true` in a non-production environment. The legacy principal does not establish durable enterprise tenant membership; production activation remains forbidden.

A `published` result in this initial vertical slice means only that the
preliminary local validation gate passed, not that company/contact claims are
independently verified. Existing stage markers are architectural placeholders,
not proof of seven fully operational distributed services.

## Field freshness

A general organization verification does not establish field-specific freshness. Missing field verification timestamps are exposed as unknown dimensions and receive zero freshness credit. Future timestamps receive zero credit. Legacy decay constants and scheduling remain pending approved policy integration.

## Implementation dependencies

The target freshness service now classifies supplied field-level policy state
as current, due, unknown or suppressed. Missing/future successful verification,
missing evidence hash or inconsistent due time remains unknown. A failed check
records an attempt and caller-selected next recheck without changing last
success, evidence hash or policy due time. This is pure state logic; durable
leases, source authorization, scheduled work, governed verification updates
and S6/S7 publication remain pending.


Stage 2 has a local deterministic JSON-LD Organization extractor over
checksum-verified staged HTML. It emits only name and website candidates with
an immutable observation reference (scope, source ID and policy version,
observation hash, artifact reference/checksum) and exact evidence path. The
application rejects staged scope, observation ID, reference and checksum mismatches before
extraction. It does not corroborate a domain,
approve source rights, use a model, or write master facts. Input bytes and
candidate/script counts are caller-bounded. The approved metadata label is
not a substitute for current source-policy authorization.
Extraction now returns an explicit candidate-or-issue outcome. Invalid UTF-8,
malformed JSON-LD and absence of an organization candidate are distinguishable;
any malformed JSON-LD in the artifact withholds all candidates for caller
review or quarantine. The local path does not enqueue retry or quarantine work.
Stage 2 emits a structured operational event with hashed scope/artifact
references, candidate count and enumerated issue codes. It does not log
extracted values, source content, contact values or exception messages. The
application logging configuration determines routing and retention; central
collector/alert wiring remains pending.

Candidate taxonomy releases have a bounded, pure structural check for unique
category IDs, existing parents, acyclic hierarchy, valid alias targets and
normalized multilingual alias collisions. A passing check does not activate a
release or authorize category mappings. Governed release approval, change
compatibility, rollback and persistence remain pending.

Stage 2 can also assess a website candidate against bounded, same-scope,
same-host evidence signals. Name agreement alone remains insufficient; a
location or authoritative contradiction reports conflict even when other
signals support the candidate. Each signal carries its observation and bounded
evidence path, and the result retains the input evidence for review. Reporting corroboration present does not
verify domain ownership or authorize an official-domain claim. Signal trust,
source authority and promotion policy remain owner-gated.


Stage 6 has a pure approval preflight over a caller-supplied authoritative
state snapshot. It rejects expired, incomplete, cross-scope, stale identity,
claim, master, source-policy, policy, and suppression fences. A clear result
also requires a timezone-aware decision time no later than evaluation and an
expiry after that decision; pinned version maps are copied immutably. A clear result
does not authorize publication: the durable commit must repeat these checks
atomically and produce a committed receipt. The approval handoff and physical
publication contract still need named owner approval.
Stage 6 also classifies caller-fetched commit evidence by operation ID,
snapshot, version and projection state. Missing catalog evidence is held as
an unknown commit; matching catalog evidence without a receipt requires
receipt confirmation; projection repair requires a matching committed receipt.
This classifier performs no retry, write, cleanup or projection repair.

Stage 7 has a pure projection event fence over caller-supplied cursor,
publication reference and authority observations. It identifies exact
duplicates, older events, version gaps, conflicts and missing receipt or
policy/suppression proof. An apply-candidate result is not permission to
mutate search: the future transactional inbox must refetch authority and fence
the event and projection version atomically. Physical schema, rebuild,
authorization and serving remain pending approval and implementation.

The target Stage 5 service evaluates pinned, reference-only field claims
through a local application entrypoint that verifies staged bytes and scope
before applying hard evidence, source-rights, suppression, conflict and field-specific
verification gates. Required company fields come from explicit policy input;
contact failures do not block an otherwise eligible company. The local evidence
handoff verifies staged manifest scope, approved rights label, bytes and SHA-256
before passing references to the evaluator. Labels are not legal approval
artifacts. Protected contact claims remain ineligible until named owners approve
verification and its durable controls. Quality scoring, durable decisions/outbox,
current-rights checks and publication approval remain pending.
This path returns eligibility only and has no approval, durable decision,
outbox, or publication side effect. It evaluates the supplied immutable
snapshot; current authority and suppression must still be rechecked by a
durable decision writer.

Stage 3 has conservative, pure name, DNS-host and identifier normalization
helpers. They do not allocate identities, validate jurisdiction-specific
registrations, decide matches, or authorize merges. Callers must
retain original source values alongside normalized signals. Invalid/ambiguous
values remain unknown rather than becoming strong match evidence.
Stage 2 name and website candidates can now be prepared into bounded Stage 3
name/domain lookup keys while retaining their original evidence-linked claims.
The website URL is parsed to a DNS host for blocking only; it is not an
official-domain decision or a merge signal.
The candidate handoff preserves the full pinned observation reference; it is
still not a durable claim ID/version or source-rights approval.

Stage 3 also has a pure candidate selector over supplied indexed blocks. It
deduplicates matching references within a scope, caps each block and the total
candidate set, and returns every deferred key for later partitioning or review.
Repository queries must enforce the same limits before loading blocks. A
candidate is not evidence for merging. Registration signal comparison now
classifies exact, conflicting, missing and cross-scope signals. A conflict
overrides an exact signal in another namespace. Callers must validate the
referenced evidence before constructing signals. A bounded cluster guard now
checks supplied cannot-link and hierarchy constraints across proposed members,
including a transitive bridge and existing internal contradiction. A clear
guard result is not merge approval: complete current constraints, version
fencing, probabilistic matching and merge policy remain pending.

The target discovery service now has a pure source-policy decision boundary.
It denies unknown, draft, revoked, expired, stale-version, out-of-scope and
over-budget collection intents. This does not register approved source records,
verify an approval artifact, activate a connector or perform collection.
Collection stays disabled until the named source/legal owners approve the
source matrix and the dispatch path enforces the current policy transactionally.

1. Complete production identity and tenant authorization.
2. Test transactional publication and tenant isolation against PostgreSQL.
3. Add versioned per-stage contracts and Temporal execution.
4. Implement real discovery adapters, extraction and source provenance.
5. Implement validated entity resolution and contact intelligence.
6. Implement DuckLake/S3 evidence and manifest publication.
7. Add freshness, serving, UI, observability and hybrid deployment.
8. Pass security, performance and recovery gates before enabling production.
