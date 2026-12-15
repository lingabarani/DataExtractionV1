# ADR 0003: DuckLake-managed master storage

## Status

Proposed for architect, data and security review. Physical catalog, object
layout and retention contracts remain open.

## Context

The selected target separates local processing from durable AWS data. Local
filesystem or MinIO staging is not a committed master snapshot. Cross-boundary
publication cannot assume an atomic transaction across local PostgreSQL,
DuckLake, S3 and RDS.

## Selected decision

- Use DuckDB and Arrow/Parquet for bounded processing. Store eligible master
  Parquet through DuckLake-managed snapshots on private S3. Standard RDS
  PostgreSQL holds operational, catalog and search data; local PostgreSQL
  holds on-premises control and Temporal persistence.
- Stage exact approved artifacts with checksums, size, object version, scope,
  rights and retention references. Incomplete uploads are never referenced by
  a committed master snapshot. A catalog-confirmed snapshot/version and
  operation receipt are the publication evidence.
- Keep evidence, staging, snapshots, quarantine and exports under scoped
  access, encryption and lifecycle policy. Cleanup checks live snapshot
  references, legal hold and erasure duties before object deletion.
- MinIO/local filesystem is optional staging only. It does not replace durable
  S3 or prove a production commit.

## Verification before activation

Test object hash and scope checks, concurrent version fences, crash recovery
before/after upload and commit, lost receipt response, snapshot consistency,
restore and retention/erasure behavior using real version evidence.

## Approval still required

Physical schema and catalog topology, bucket/key and IAM/KMS policies,
retention and legal-hold rules, transfer limits, capacity and rollback plan.

## Basis

`DataExtraction_Final_Complete_Enterprise_Technical.docx`, decisions D-01/D-03,
sections 3 and 14–15, logical schema and commit-phase tables.
