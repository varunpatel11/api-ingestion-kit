# api-ingestion-kit

[![CI](https://github.com/varunpatel11/api-ingestion-kit/actions/workflows/ci.yml/badge.svg)](https://github.com/varunpatel11/api-ingestion-kit/actions/workflows/ci.yml)

A Python toolkit for loading data from REST APIs into a Bronze/Silver lakehouse layout. Each source is described in YAML (auth, pagination, rate limits, dataset contracts) instead of hand-written client code, and one shared runtime handles retries, API quotas, idempotent S3 landing and data-quality checks. The whole pipeline runs offline: an end-to-end sample drives a mock vendor API through Temporal, S3 (moto) and DuckDB.

## Architecture

```mermaid
flowchart LR
    SPEC["Connector YAML<br/>+ OpenAPI contract"] --> CONN["api-connectors<br/>DeclarativeRestConnector"]
    CONN --> HTTP["source-kit HTTP client<br/>allowlist, rate limit, quota, retry"]
    HTTP --> PAGE["Pagination and<br/>async exports"]
    PAGE --> S3["S3 landing<br/>raw + bronze JSONL + run manifests"]
    S3 --> WH["DuckDB<br/>Bronze to Silver SQL + DQ checks"]
    TEMP["Temporal worker<br/>workflow + schedules"] --> PAGE
    TEMP --> WH
    CONN --> MCP["MCP stdio server<br/>read-only tools"]
```

## Key features

- **Declarative connectors**: a YAML spec defines base URL, auth, limits and streams. Pagination supports offset, page, cursor, link header, next URL, time windows and async exports.
- **Auth**: API key, bearer, basic and OAuth2 client credentials with proactive token refresh and a single replay on 401.
- **Guarded HTTP client**: host and method allowlist (read-only by default), token-bucket rate limiting, backoff that honours `Retry-After`, and a per-run quota budget.
- **Idempotent landing**: append-only S3 writes with SHA-256 manifests (`if_absent=True` supports atomic `IfNoneMatch="*"` puts). Export markers use conditional puts (`IfNoneMatch="*"`), and watermarks advance with ETag compare-and-swap (`IfMatch`) while rejecting format/timezone changes and regressions. A rerun for the same date skips data already landed.
- **Contracts and data quality**: YAML dataset contracts, CSV parsing by header name, Bronze to Silver SQL on DuckDB and SQL assertions for data quality.
- **Orchestration**: Temporal workflow, activities, schedules and retry policies.
- **Secret redaction**: tokens, keys and configured secret values are scrubbed from errors, logs and run manifests.
- **MCP tools**: a read-only MCP server exposes connector metadata and streams that do not spend API quota.

## Repository layout

```text
packages/
  source-kit/          core runtime and `source-kit` CLI (package: source_kit)
  api-connectors/      declarative REST engine, mock "Acme" vendor, MCP tools
examples/
  acme-source-sample/  config, contracts, Bronze/Silver SQL, DQ SQL, Temporal pipeline, E2E test
tests/                 workspace checks (lockstep versions, import boundary)
```

## Quickstart

Requires Python 3.12 and [uv](https://docs.astral.sh/uv/).

```bash
uv sync --all-packages --group dev

# Lint, type check and test (same steps as CI)
make verify

# Validate the sample source and plan a run
uv run source-kit --repo examples/acme-source-sample validate
uv run source-kit --repo examples/acme-source-sample plan 2026-12-01
```

## Testing

CI runs `ruff`, `mypy` and `pytest` with outbound network sockets disabled. The end-to-end test runs the sample source through a Temporal workflow (time-skipping test server), moto-backed S3 and Secrets Manager, and DuckDB. It checks rerun idempotency and injects faults: a dropped CSV column, repeated 429 rate limits, a failed async export and an exhausted API quota.

## Tech stack

Python 3.12, uv workspace, httpx, Pydantic, boto3 (S3, Secrets Manager), Temporal (temporalio), DuckDB, SQLGlot, OpenTelemetry API, MCP, pytest, moto, ruff, mypy, GitHub Actions.

## Design decisions and trade-offs

- **Config over code, with a hard boundary.** Connectors are YAML plus small Python hooks. The `source-kit` runtime never imports `api-connectors`, and a test enforces it, so the core stays vendor-agnostic.
- **Idempotency through S3 conditional writes, not a state database.** Export markers and watermarks live next to the data. Retries and reruns cannot create duplicate vendor exports. The cost is a dependency on S3 conditional-write support.
- **Quota-spending calls are never retried automatically.** The MCP server also hides those streams. A failed export then needs a manual rerun, which is cheaper than a silent second charge from the vendor.
- **Schema drift is visible, not fatal.** CSVs are read by header name, never by position. A missing column becomes NULL and is flagged in Silver instead of failing the load or shifting values.
- **Warehouse SQL runs locally.** Bronze and Silver SQL is written in Databricks SQL and transpiled to DuckDB with SQLGlot, so transforms and checks run in CI without a cluster. Transpilation will not catch every dialect difference.

## License

MIT. See [LICENSE](LICENSE).

## Built with AI assistance

Designed and directed by Varun Patel; AI tools (Claude) assisted with drafting code, tests and documentation under review.
