# Git Conventions

## Branching Model

- `main`: Always deployable/verifiable baseline. Direct force-pushes are disallowed.
- Feature branches: `feat/<stage-or-module>-<short-slug>` (e.g., `feat/stage1-source-registry`)
- Bug fix branches: `fix/<scope>-<short-slug>`
- Refactor/chore branches: `refactor/<scope>-<short-slug>`, `chore/<scope>-<short-slug>`

## Commit Message Format (Conventional Commits)

```text
<type>(<scope>): <imperative summary>

[optional body explaining why]
```

Allowed types:
- `feat`: New stage capability, connector, endpoint, or workflow
- `fix`: Bug fix or test correction
- `refactor`: Code restructuring without behavioral change
- `chore`: Build, dependency pins, or tooling updates
- `docs`: Documentation changes
- `test`: Adding or updating tests
- `sec`: Security, SSRF, secret redaction, or tenant-isolation improvements

## Hygiene Rules

1. Never commit `.env`, API keys, tokens, credentials, or `.sqlite`/`.duckdb`/`.parquet` artifacts in `data/`.
2. Never add OpenSearch, OpenStreetMap/Overpass, AWS Bedrock/Aurora, or SMTP probing.
3. Ensure `ruff check`, `mypy`, and relevant `pytest` suites pass before merging to `main`.
4. Maintain LF line endings for code/config files and CRLF for `.ps1`/`.bat` scripts (enforced via `.gitattributes`).
