# V2 implementation status and decision gates

Status snapshot: 13 December 2026. This page records implementation evidence
for planning and review. It does not approve a contract, source, schema,
deployment, or production activation.

## Authority and sequence

The selected design is in
`docs/docs/architecture docs/DataExtraction_Final_Complete_Enterprise_Technical.docx`:
sections 2–6 and decision table D-01–D-08 define the hybrid target and seven
logical stages. Section 6 labels the field contracts **proposed, freeze at P0**.
Section 15 labels the Stage 6 transactional protocol **proposed, P0 contract
freeze**. The phase table places target ADR, source/scope policy, schema and
contract approval in P0 before durable acquisition and identity work. Selected
technology is therefore implementation direction, not evidence that all
physical contracts or owner signoffs are complete.

## Current target-state evidence

| Area | Current repository evidence | Next required proof |
|---|---|---|
| P0 foundation | Target typed configuration, bounded PostgreSQL pool/UOW, local PostgreSQL/Temporal Compose and candidate event schemas have local checks. `scripts/validation/validate_local_ready.py` passed 182 tests, a read-only PostgreSQL query, and both local service health checks on this snapshot. | Reviewed contracts, physical schema, migration and role model; actual worker/service readiness and replay tests. A healthy dependency is not a running pipeline. |
| Module boundaries | `tests/architecture/test_import_boundaries.py` checks core dependency direction and target service-to-service imports through public interfaces. `test_workflow_boundaries.py` rejects direct I/O and service imports in target Temporal workflow modules. | Architect-approved target ADRs, complete import graph, workflow replay tests and removal of legacy compatibility wrappers after replacements are verified. Static import scanning does not prove runtime determinism or dependency isolation. |
| S1 source and evidence | `services/discovery` has a default-deny policy decision that checks approval expiry at explicit dispatch time, preventing backdated requests from extending rights. `packages/infrastructure` can stage and verify bounded local evidence with a manifest. | Named source/legal rights and cohort approval, durable source registry, adapters, transactional checkpoints, and interrupted-page recovery. Collection remains disabled. |
| S2 enrichment | `services/enrichment` extracts bounded JSON-LD Organization name/website candidates from verified local bytes. Candidates retain observation/source/policy/artifact provenance, and the observation ID must match the staged artifact ID; malformed data has explicit issues and safe operational logging. Candidate taxonomy releases receive bounded hierarchy and direct-alias structural validation. A pure domain assessment retains bounded, source-linked paths for name, location and authoritative signals; any contradiction reports conflict. | Approved source-policy dispatch, persistent claim IDs/versions, authoritative signal trust and official-domain promotion policy, governed taxonomy release activation and typed attributes, model/prompt controls, bilingual gold-set evaluation. No master facts are written. |
| S3 identity | `services/entity-resolution` has conservative normalization, candidate key preparation, bounded in-memory block selection, registration comparison and cluster constraint checks. | Approved identity schema and scoped registry, indexed bounded lookup, calibrated Splink/RapidFuzz model/version, complete current constraints, transactional allocation and merge/unmerge ledger. `data/migrations/onprem-postgres/024_v2_observation_master_search.sql` is a legacy vertical-slice schema, not this target registry. |
| S4 protected contacts | Target `services/contact-intelligence` modules remain scaffolds. Stage 5 keeps contact claims ineligible. | Named legal/privacy and security approval, protected storage/access/verification design, false-positive and opt-out tests. Verification remains disabled. |
| S5 validation | `services/validation` verifies local staged evidence and applies deterministic field hard gates. `contracts/events/v1/validation_completed.json` is a candidate handoff. | Approved claim and decision contracts, current authoritative policy/suppression check, durable decision and approval outbox in one transaction, quality evaluation and stale-decision tests. Local eligibility is not an approval. |
| S6 publication | `services/master-data` has pure approval preflight and receipt/catalog/projection evidence classification. Target adapter and commit modules remain scaffolds. | Approved commit protocol, exact staged manifest and signed intent, DuckLake/S3 transaction, operation/version fence, committed receipt, outbox and crash recovery with real snapshot evidence. No publication side effect is enabled. |
| S7 serving and freshness | Target search-serving has a pure committed-event projection fence for duplicate, stale, gap, conflict and authority-hold outcomes; it cannot write projections. The target freshness service has a pure field-state classifier and failed-attempt transition; no scheduler or durable verification update. The older `enterprise_v2` search slice and migration 024 do not prove the selected projection design. | Transactional inbox and committed-event projection, tenant/field enforcement, PostgreSQL FTS/trigram and keyset queries, durable freshness state/leases, reconciliation and rebuild tests. |
| Runtime and apps | Target `apps/api`, `apps/publication-adapter` and `orchestration/temporal` contain many scaffolds; worker bootstrap reports configuration validation separately from actual registered pools. Legacy portals and APIs are not target acceptance evidence. | Seven deterministic workflows with activity I/O, nine bounded pools, durable jobs, authorized customer/admin flows, static delivery and qualified hybrid bridge. |
| Release | Local foundation gate is narrow; the independent V2 contract/PostgreSQL regression suite exists. | G3–G14 functional, isolation, recovery, performance, security, UAT and controlled deployment evidence. No production activation. |

## Broader suite observation

On 13 December 2026, `pytest --collect-only -q` collected 1,395 tests. A
broader `tests/unit tests/contract tests/architecture` run was stopped after
the first classified failure: 162 passed, 48 skipped, and the legacy
`tests/unit/backend/test_agent2_p0_production_readiness.py` live-PostgreSQL
outbox replay test failed because its expected `UPLOADED` row remained
`PENDING`. That test uses the older `packages/infrastructure/kg_ingestion_bridge.py`
and `storage_lakehouse.py` path; it is not evidence about the selected V2
DuckLake publication protocol. The earlier unrestricted broad run was
interrupted after it became slow and yielded no further classification.
The broad suite is therefore not green. Its live database dependencies must
be isolated before a complete rerun; the 182-test target local gate remains
the only currently passed local target check recorded above.

## Decisions to close before durable target implementation

1. **Architect and data/integration owners:** approve the target ADRs, field
   serialization/version compatibility, physical schema ownership, identity
   keys and Stage 5/6 approval, intent, receipt and event contracts. Evidence:
   handbook sections 6, 13–15 and logical schema table; candidate files in
   `contracts/`; target ADRs `docs/adr/0001-modular-monorepo.md` through
   `0005-controlled-publication.md` are now proposed review drafts, not
   accepted decisions.
2. **Source and legal/privacy owners:** approve the source matrix, permitted
   scope/fields, retention and active cohort before any collection. Evidence:
   handbook sections 7–8 and failure table; `services/discovery` currently
   contains only a decision boundary.
3. **Privacy and security owners:** approve protected-contact verification,
   encryption/access, suppression and erasure controls before S4 is enabled.
   Evidence: handbook section 12 and logical schema table.
4. **Architect/model owner:** approve calibrated identity model, version and
   review policy. The handbook selects Splink/RapidFuzz in section 11;
   `requirements.txt` pins Splink but not RapidFuzz. The legacy linker under
   `packages/pipeline/` contains hardcoded auto-merge thresholds and is not
   suitable as target policy.
5. **Production owners:** sign off security, capacity, restore, replay, tenant
   isolation and rollout gates before hybrid activation. Evidence: handbook
   phases P4–P5 and gates G9–G14.

## Build order after decisions

Freeze the P0 contracts and schema with owners, then implement the S1 durable
source/evidence and S2 claim path. Follow with S3 scoped identity and S4
protected controls, then S5 atomic approval, S6 confirmed publication and S7
projection/freshness. Wire Temporal activities and API/jobs around those
durable service boundaries, qualify both portals, then execute the handbook's
security, scale, recovery and hybrid release gates. Continue isolated local
tests before each approval; do not infer end-to-end readiness from the local
foundation gate.
