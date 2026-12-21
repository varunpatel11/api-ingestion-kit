# Changelog

## [0.1.0] - 2026-12-01

- Initial release of `source-kit` and `api-connectors` lockstep workspace plus `examples/acme-source-sample`.
- Declarative REST connector engine (`offset`, `page`, `cursor`, `link_header`, `next_url`, `time_window`, `async_export`), OAuth2/API-key/Bearer/Basic/custom auth, token-bucket rate limiting, quota budgets, and log/error redaction.
- Append-only S3 landing with SHA-256 manifests, conditional state markers, Temporal workflow/activity/schedule primitives, DuckDB + SQLGlot local SQL deploy/DQ runner, MCP tool wrapper, and Acme Retail dummy E2E suite.
