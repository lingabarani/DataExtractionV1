# ADR 0005: Controlled Stage 6 publication

## Status

Proposed for architect, data/integration, privacy and security review. The
handbook labels the exact transactional protocol a P0 contract-freeze item;
this draft does not authorize a publication path.

## Context

Stage 5 must approve exact eligible fields from pinned evidence and current
policy. Stage 6 is the only business publication authority. AWS applies an
approved intent but cannot invent approval. Local, catalog, object and RDS
effects do not share a distributed transaction.

## Selected decision

- Stage 5 writes its decision and approval outbox together, pinning approval
  ID, scope, eligible fields, identity/claim/master/source/policy/suppression
  versions, expiry and reasons. A dependency change invalidates the approval.
- Stage 6 rechecks current authority, rights, suppression, immutable inputs
  and expected master version. It prepares an operation ID, signed intent and
  manifest for exact staged objects. Duplicate operation ID with changed
  payload is a conflict; no API/admin override is allowed.
- The authenticated AWS adapter verifies scope, artifact hashes and operation
  and version fences, serializes competing commits, applies only approved
  DuckLake rows and records the catalog snapshot/version. Only a confirmed
  committed receipt advances local publication state.
- Reconcile an unknown commit from operation/catalog status before any retry.
  Relational receipt/outbox and consumer inbox/projection fences are atomic
  within their own database boundaries. Old events cannot resurrect
  tombstones; governance deny is checked at serving egress.
- Retention and cleanup cannot remove objects referenced by a live snapshot
  or violate legal hold and erasure obligations.

## Verification before activation

Exercise crashes before upload, after upload, after commit, after receipt and
before outbox; lost response, duplicate/out-of-order event, concurrent writer,
stale approval, suppression race and restore. Demonstrate no unapproved
mutation, duplicate version, lost acknowledged write or orphan live reference
using actual DuckLake/RDS/S3 or a qualified local equivalent.

## Approval still required

Exact approval/intent/manifest/receipt/event serialization, signature and
transport protocol, physical schema, role policy, retry/cleanup semantics and
owner signoff. Local preflight and reconciliation classifiers are not a commit.

## Basis

`DataExtraction_Final_Complete_Enterprise_Technical.docx`, sections 13–15,
commit-phase table and acceptance gates G6/G11; `AGENTS.md` database and
security rules.
