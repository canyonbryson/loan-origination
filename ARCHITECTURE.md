# SoFi Loans Mini-Platform Architecture

This document describes the full target architecture for the platform, including service boundaries, event contracts, reliability patterns, and the event timeline/replay model.

## Goals

Functional goals:
- Accept and persist loan applications
- Run fraud checks and underwriting asynchronously
- Publish downstream decision and notification events
- Provide a full platform event timeline and replay capability

Non-functional goals:
- Reliable delivery under at-least-once semantics
- Idempotent consumers and invariant protection in storage
- Recoverability through DLQ and replay
- Clear event contracts and consistent topic/key conventions

## Services

- `loan-origination-api`
  - REST: create/read applications
  - Writes `loan_applications`
  - Uses outbox table for reliable publish

- `fraud-service`
  - Consumes `loan.applications.submitted`
  - Writes `fraud_checks`
  - Publishes `loan.fraud.completed`

- `application-joiner`
  - Joins submitted + fraud streams by `applicationId`
  - Publishes `loan.applications.ready`

- `underwriting-worker`
  - Consumes `loan.applications.ready`
  - Writes `loan_decisions`
  - Publishes `loan.decisions.made`

- `notification-service`
  - Consumes `loan.decisions.made`
  - Writes `notifications`
  - Publishes `loan.notifications.sent`

- `event-ledger-service`
  - Consumes all platform and DLT topics
  - Writes `event_ledger`
  - Exposes event query, stream, and replay APIs

- `frontend/demo-ui`
  - Event Timeline UI using ledger APIs and SSE

## Topics and Keys

Primary topics:
- `loan.applications.submitted`
- `loan.fraud.completed`
- `loan.applications.ready`
- `loan.decisions.made`
- `loan.notifications.sent`

DLT topics:
- `<originalTopic>.dlt`

Keying convention:
- Use `applicationId` as message key for per-application ordering
- Use `memberId` only for explicitly member-scoped topics

## Canonical Event Envelope

All events carry:
- `eventId: UUID`
- `occurredAt: Instant`
- `schemaVersion: Int`
- `eventType: String`
- `applicationId: UUID`

Primary payloads:
- `LoanApplicationSubmitted`: `memberId`, financial and credit fields
- `FraudCheckCompleted`: `result`, `riskScore`, `reasonCodes`
- `ApplicationReadyForDecision`: fraud result + underwriting inputs
- `LoanDecisionMade`: `memberId`, `decision`, `reasonCodes`
- `NotificationSent`: `memberId`, `channel`, `template`, `status`

## Data Ownership and Tables

Origination:
- `loan_applications`
- `outbox_events`

Fraud:
- `fraud_checks`
- `processed_events`

Underwriting:
- `loan_decisions`
- `processed_events`

Notification:
- `notifications`
- `processed_events`

Ledger:
- `event_ledger`
- optional `dead_letter_events`
- optional `processed_events`

## Critical Reliability Patterns

### 1) Outbox pattern in origination

Transactional write path for `POST /applications`:
1. Start DB transaction
2. Insert `loan_applications`
3. Insert `outbox_events` with serialized event payload
4. Commit
5. Background publisher delivers to Kafka and marks outbox row as published

Failure handling:
- On publish failure: increment `attempt_count`, store `last_error`
- Apply bounded retries/backoff and mark permanent failures as `FAILED`

### 2) Consumer retry + DLT

All consumers use:
- `DefaultErrorHandler`
- 3 attempts with backoff 1s -> 2s -> 4s
- `DeadLetterPublishingRecoverer` to `<originalTopic>.dlt`
- Preserve key and useful headers for triage

### 3) Idempotency

All consumers persist processed event IDs:
- `processed_events(event_id PK, consumer, processed_at)`
- Skip processing when event already recorded
- Combine with domain uniqueness constraints (for example, one decision per application)

## Stream Join: Ready-for-Decision Event

Join inputs:
- `loan.applications.submitted`
- `loan.fraud.completed`

Join key:
- `applicationId`

Join output:
- `loan.applications.ready`

Reference approach:
- Kafka Streams with event-time from `occurredAt`
- 10-minute join window with 2-minute grace
- Emit only when both sides are present
- Track join misses and key corrections via metrics/logging

## Event Ledger and Ordering

The ledger service persists every consumed event with:
- topic, partition, offset, key
- event metadata (`eventType`, `eventId`, `occurredAt`)
- payload and ingest timestamp

Ordering for UI:
- Primary: `occurred_at ASC`
- Tie-break: `topic ASC, partition ASC, offset ASC`

Important note:
- Kafka guarantees ordering per partition, not globally.
- Ledger ordering is a platform-defined deterministic ordering for timeline UX.

## Replay Model

Ledger service APIs:
- `GET /events` with cursor pagination
- `GET /events/stream` for live updates (SSE)
- `POST /replay` to republish historical events

Replay namespace:
- Prefer `loan.replay.*` topics to avoid accidental side effects on primary consumers.

## End-to-End Sequence

1. Origination receives application and writes app + outbox.
2. Outbox publishes submitted event.
3. Fraud consumes and publishes fraud completion.
4. Joiner emits ready-for-decision.
5. Underwriting decides and publishes decision.
6. Notification sends and publishes notification event.
7. Ledger records all primary + DLT events.
8. UI queries history and tails live stream.
