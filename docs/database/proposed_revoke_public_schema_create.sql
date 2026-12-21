# Proposed Forward-Safe Security Migration: Revoke PUBLIC CREATE on Core Schemas
# DO NOT apply directly into packages/infrastructure/migrations/ until uncommitted
# developer WIP migration 027_gmaps_stage1.sql is finalized and assigned a permanent version.
#
# Pre-verified live ACLs on 127.0.0.1:5432/dataextraction:
#   identity_resolution    : {postgres=UC/postgres,=UC/postgres,dex_user=UC/postgres}
#   master_dataextraction  : {postgres=UC/postgres,=UC/postgres,dex_user=UC/postgres}
#   raw_dataextraction     : {postgres=UC/postgres,=UC/postgres,dex_user=UC/postgres}
#   search_dataextraction  : {postgres=UC/postgres,=UC/postgres,dex_user=UC/postgres}
#   staging_dataextraction : {postgres=UC/postgres,=UC/postgres,dex_user=UC/postgres}
#
# `dex_user` already owns explicit USAGE, CREATE (`UC`).
# Run inside a transaction on a restored staging copy of the pg_dump backup first.

BEGIN;

REVOKE CREATE ON SCHEMA raw_dataextraction FROM PUBLIC;
REVOKE CREATE ON SCHEMA staging_dataextraction FROM PUBLIC;
REVOKE CREATE ON SCHEMA identity_resolution FROM PUBLIC;
REVOKE CREATE ON SCHEMA master_dataextraction FROM PUBLIC;
REVOKE CREATE ON SCHEMA search_dataextraction FROM PUBLIC;

-- Optional rollback (do NOT revert to PUBLIC in production; grant to a named role instead):
-- GRANT USAGE, CREATE ON SCHEMA <schema_name> TO <named_role>;

COMMIT;
