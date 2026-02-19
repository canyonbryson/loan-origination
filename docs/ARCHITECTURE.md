# Detailed Architecture — SoFi Loans Mini-Platform

## 1. Context

The platform models a realistic event-driven lending pipeline and includes reliability controls that are commonly required in financial systems:
- durable publish (outbox)
- idempotent consumers
- retries with backoff and dead-letter routing
- replayable event history for support and debugging

## 2. Platform Components

### 2.1 Microservices

- `loan-origination-api`
  - Owns application ingestion and write model
  - REST endpoints: create/read application
  - Outbox writer + publisher

- `fraud-service`
  - Consumes submitted applications
  - Computes fraud signal (`PASS|FAIL|REVIEW`)
  - Publishes fraud completion events

- `application-joiner`
  - Joins origination + fraud streams by `applicationId`
  - Publishes readiness event for underwriting

- `underwriting-worker`
  - Consumes readiness events
  - Executes underwriting logic
  - Persists decision and publishes decision event

- `notification-service`
  - Consumes decisions
  - Persists notification records
  - Publishes notification outcome events

- `event-ledger-service`
  - Consumes all platform and DLT topics
  - Persists immutable ledger records
  - Serves event history, live stream, and replay APIs

- `frontend/demo-ui`
  - Timeline and filtering UI over ledger APIs

### 2.2 Infrastructure

- Postgres (service databases)
- Kafka-compatible broker (Redpanda)
- Kafka UI/Console (optional but recommended)

## 3. Topics

Primary topics:
- `loan.applications.submitted`
- `loan.fraud.completed`
- `loan.applications.ready`
- `loan.decisions.made`
- `loan.notifications.sent`

DLT topics:
- `loan.applications.submitted.dlt`
- `loan.fraud.completed.dlt`
- `loan.decisions.made.dlt`
- `loan.notifications.sent.dlt`
- plus `<originalTopic>.dlt` for any additional consumer topic

Key convention:
- `applicationId` as key for application-scoped ordering

## 4. Event Contracts

Required base fields for every event:
- `eventId: UUID`
- `occurredAt: Instant`
- `schemaVersion: Int`
- `eventType: String`
- `applicationId: UUID`

### 4.1 LoanApplicationSubmitted

Fields:
- `memberId`
- `requestedAmountCents`
- `annualIncomeCents`
- `creditScore`
- `dtiBps`

### 4.2 FraudCheckCompleted

Fields:
- `result: PASS|FAIL|REVIEW`
- `riskScore: Int`
- `reasonCodes: List<String>`

### 4.3 ApplicationReadyForDecision

Fields:
- `fraudResult`
- underwriting input fields (or references)

### 4.4 LoanDecisionMade

Fields:
- `memberId`
- `decision`
- `reasonCodes`

### 4.5 NotificationSent

Fields:
- `memberId`
- `channel: EMAIL|SMS`
- `template`
- `status: SENT|FAILED`

## 5. Persistence Model

### 5.1 Origination

- `loan_applications`
- `outbox_events`
  - `id`, `aggregate_id`, `aggregate_type`, `event_type`, `payload`
  - `status`, `created_at`, `published_at`, `attempt_count`, `last_error`

### 5.2 Fraud

- `fraud_checks`
- `processed_events`

### 5.3 Underwriting

- `loan_decisions`
- `processed_events`

### 5.4 Notification

- `notifications`
- `processed_events`

### 5.5 Event Ledger

- `event_ledger`
  - topic, partition, offset, key
  - event metadata and payload
  - unique index on `(topic, partition, offset)`
- optional `dead_letter_events`

## 6. Reliability Design

### 6.1 Outbox Publish

- API request does not publish directly to Kafka.
- Request transaction writes both domain row and outbox row.
- Background publisher flushes outbox in order and updates status.

### 6.2 Retry, Backoff, DLQ

Consumer policy:
- max attempts: 3
- backoff: 1s, 2s, 4s
- terminal routing: dead-letter topic

Implementation pattern:
- `DefaultErrorHandler`
- `DeadLetterPublishingRecoverer`
- preserve key and source metadata headers

### 6.3 Idempotency

DB-backed business consumers (`fraud-service`, `underwriting-worker`, `notification-service`) check
`processed_events` by `eventId` before side effects.

`event-ledger-service` enforces idempotency with unique `(topic, partition, offset)` and
`application-joiner` relies on Kafka Streams state semantics.

## 7. Stream Join Strategy

Inputs:
- submitted application stream
- fraud completion stream

Join behavior:
- key-based join on `applicationId`
- event-time from `occurredAt` (fallback to record timestamp on parse failure)
- 10-minute window with 2-minute grace
- emit `ApplicationReadyForDecision` only when both sides are present
- normalize blank/mismatched keys to payload `applicationId` before joining

Known edge case:
- if one side never arrives, no joined output is produced

## 8. Event Ledger APIs

- `GET /events?afterCursor=...&limit=200`
- `GET /events/stream` (SSE)
- `POST /replay/latest`
  - latest submitted application
  - default primary topics + matching `.dlt` topics
  - republish to `loan.replay.*`
- `POST /replay`
  - from timestamp
  - optional topic filter
  - republish to `loan.replay.*`

## 9. Timeline Ordering Contract

UI order uses ledger cursor semantics:
1. `occurred_at`
2. `topic`
3. `partition`
4. `offset`

This is deterministic and stable for pagination and live merging.

## 10. End-to-End Acceptance Goals

- Submitted application persists even if Kafka is temporarily unavailable
- Fraud and underwriting are decoupled and reliable
- No poison message blocks a consumer group permanently
- Timeline UI shows complete event history and live updates
- Replay supports controlled historical reprocessing
