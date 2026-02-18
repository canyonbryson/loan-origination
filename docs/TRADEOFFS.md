# TRADEOFFS.md

## 1) Synchronous API + Asynchronous Underwriting

Chosen:
- Origination writes immediately and publishes an event.
- Underwriting runs asynchronously from Kafka.

Tradeoff:
- Better decoupling and burst handling.
- Eventual consistency: decision is not immediate.

## 2) Simple DB+Publish vs Outbox

Chosen:
- Origination does direct DB write then Kafka publish.

Tradeoff:
- Faster implementation for demo scope.
- Does not fully eliminate dual-write risk.

Follow-up:
- Outbox pattern is the next reliability upgrade.

## 3) Duplicated Event DTOs vs Shared Contract Module

Chosen:
- DTOs duplicated in both services.

Tradeoff:
- Faster for a 1-day build.
- Risk of contract drift across services.

Follow-up:
- Introduce shared contract module or schema-registry-based governance.

## 4) Consumer Idempotency via `processed_events`

Chosen:
- Track processed `event_id` in DB and short-circuit duplicates.

Tradeoff:
- Strong practical safety for at-least-once delivery.
- Adds one DB write per event.

## 5) Local Platform Choice: Redpanda

Chosen:
- Redpanda for easier local startup (no ZooKeeper).

Tradeoff:
- Simpler developer experience.
- Slightly different operational behavior than some Kafka deployments.
