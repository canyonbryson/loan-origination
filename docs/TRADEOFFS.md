# Tradeoffs — SoFi Loans Mini-Platform

## 1. Outbox Pattern vs Direct Publish

Chosen:
- Outbox pattern in `loan-origination-api`.

Why:
- Eliminates most dual-write inconsistencies between DB and Kafka.

Cost:
- Additional table, scheduler/publisher logic, and operational monitoring.

## 2. Duplicated Event DTOs vs Shared Contract Module

Chosen:
- Duplicate DTOs per service for speed, with strict schema conventions.

Why:
- Faster for iterative microservice delivery.

Cost:
- Drift risk across services.

Mitigation:
- SchemaVersion discipline, contract tests, and eventual shared module/registry.

## 3. Retry+DLQ Everywhere vs Simpler Fail-Fast Consumers

Chosen:
- Standard retry/backoff + DLT for every consumer.

Why:
- Prevents poison messages from stalling consumer groups.

Cost:
- More topic surface area and operational triage responsibilities.

Mitigation:
- Consistent `<topic>.dlt` naming and optional `dead_letter_events` persistence.

## 4. Application-Level Idempotency Table vs Kafka Exactly-Once Only

Chosen:
- `processed_events` for DB-backed business consumer services.

Why:
- Keeps side effects safe under duplicate delivery and crash/retry loops.

Cost:
- Extra DB read/write per message.

Mitigation:
- Keep table narrow/indexed and combine with domain uniqueness constraints.

## 5. Dedicated Joiner Service vs Embedding Join in Underwriting

Chosen:
- Prefer dedicated `application-joiner` service.

Why:
- Clear ownership for cross-stream correlation logic.

Cost:
- Extra deployable service.

Alternative:
- Embed join in underwriting if footprint must stay minimal.

## 6. Ledger-Backed Timeline vs Reading Kafka Directly from UI

Chosen:
- Persist events in `event-ledger-service`, query via HTTP/SSE.

Why:
- Stable history independent of Kafka retention and safer UX semantics.

Cost:
- Additional storage and ingestion service.

Mitigation:
- Keep ingestion append-only and index by ordering keys.

## 7. Replay to `loan.replay.*` vs Original Topics

Chosen:
- Replay into dedicated namespace.

Why:
- Avoid accidental duplicate business side effects in production topics.

Cost:
- Need replay-aware consumers/tools.

Alternative:
- Replaying to original topics is possible for controlled lower environments only.

## 8. Ordering Strategy: Ledger Cursor vs Global Kafka Ordering

Chosen:
- UI order by `occurred_at`, then `(topic, partition, offset)`.

Why:
- Kafka is only ordered per partition; UI needs deterministic global presentation.

Cost:
- Ordering is platform-defined, not broker-global truth.

Mitigation:
- Make ordering contract explicit in API and UI.
