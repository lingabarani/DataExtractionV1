# Testing Strategy

## Goal

Prevent regressions and production bugs, especially when code is generated or refactored by AI agents.

## Documented Test Areas

The current project documentation references:

- unit tests,
- integration tests,
- E2E tests,
- load/performance tests,
- Playwright-based frontend/browser tests.

Exact commands must be taken from the current repository configuration.

## Required Test Layers

### Unit Tests

Use for:

- normalization,
- scoring,
- parsing,
- mapping,
- domain rules,
- deterministic helper logic.

### Integration Tests

Use for:

- PostgreSQL,
- migrations,
- Temporal activities,
- object storage,
- source adapters,
- search synchronization,
- FastAPI integration.

### Workflow Tests

Temporal changes should test:

- workflow behavior,
- activity failures,
- retries,
- timeouts,
- compatibility/replay where applicable.

### API Tests

Test:

- happy path,
- validation errors,
- authentication,
- authorization,
- pagination,
- failure responses.

### Frontend Tests

Test:

- key user flows,
- API error handling,
- loading/empty states,
- important form/query behaviors.

### Regression Tests

Every production/QA bug should get a regression test before or together with the fix.

## AI-Generated Code Rule

AI-generated implementation without tests is incomplete.

## Pull Request Quality Gate

At minimum, run:

```text
- configured linter
- formatter/check
- type checker if configured
- affected unit tests
- affected integration tests
- build check
```

For high-risk changes also run:

```text
- E2E tests
- migration tests
- load/performance tests
- workflow replay/compatibility checks
```

## Test Data

Do not use real credentials or sensitive personal data in fixtures.

Prefer deterministic synthetic fixtures.

## Failure Testing

Important areas:

- source timeout,
- malformed response,
- rate limit,
- database outage,
- worker restart,
- duplicate execution,
- retry safety,
- partial publish,
- search synchronization failure.

## Coverage

Coverage percentage alone is not a quality guarantee.

Prioritize business-critical and failure-path coverage.

## Independent V2 regression gate

`tests/unit` is not uniformly isolated: for example,
`tests/unit/backend/test_agent2_p0_production_readiness.py` connects to a live
PostgreSQL database and exercises the legacy geospatial lakehouse/outbox path.
Do not treat a whole-directory `tests/unit` invocation as a safe V2-only unit
gate or run it against a shared database. Use the target local gate for the
selected target slice and run legacy/live integration tests with explicit
database isolation and cleanup review.

The contract-tests workflow runs the V2 processing, migration integrity, authorization and API tests independently of legacy bootstrap, followed by real PostgreSQL 16 compatibility and publication tests against a disposable database. The trust authentication setting is restricted to the ephemeral CI service; do not reuse it in local shared or production environments. Passing this workflow does not replace the broader backend, security, full pipeline, performance or recovery acceptance gates.

The event-envelope contract test uses the pinned MIT-licensed `jsonschema` test dependency for local Draft 2020-12 validation with a format checker. It loads only checked-in schema files and does not resolve remote references. The dependency is test-only operationally, though the current consolidated requirements file installs test tools alongside runtime packages. Formal schema compatibility approval is still required before event producers and consumers are deployed.

The `observation_collected` and `master_published` V1 payload schemas validate reference-only handoffs, source policy provenance, and committed publication identity. These candidate contracts do not activate collection, verification, event dispatch, or publication. Their precise field semantics and compatibility require the documented architect approval before producers and consumers are deployed.

The candidate `validation_completed` V1 payload requires pinned identity/claim/master and policy versions, suppression epoch, reason codes and manifest references. Only approved or partial decisions may carry an approval ID and expiry. UTC timestamp syntax is enforced by schema because the current local `FormatChecker` does not validate `date-time`; calendar validity and expiry ordering still require runtime checks. It is a schema proposal, not a durable Stage 5 outbox implementation or permission to publish; data/integration/architect contract approval remains pending.
