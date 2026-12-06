# Changelog

## 0.2.0 (2026-12-06)

- Added optional `OutboxTransport.publishBatch(records)` with partial per-message failure support (`BatchPublishResult.failed`, e.g. AWS SQS `SendMessageBatch` partial failures).
- Added `replayDeadLetters(ids)` and `prunePublished(olderThan)` on `OutboxService`, `PostgresOutboxStore`, and `MemoryOutboxStore`.
- Added live `postgres:17` service-container integration test suite in GitHub Actions CI verifying concurrent `FOR UPDATE SKIP LOCKED` workers.
- Upgraded GitHub Actions npm publish workflow for native OIDC Trusted Publishing with SLSA provenance.

## 0.1.0 (2026-12-06)

- Initial release with `OutboxModule`, `OutboxService`, `OutboxRelayService`, `PostgresOutboxStore`, and `MemoryOutboxStore`.
