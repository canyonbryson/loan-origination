# TODO.md — SoFi Loans Mini-Platform Extensions

Target end-state additions:
- Notification Service (microservice)
- Fraud Service (microservice)
- DLQ + Retry/backoff for all consumers
- Outbox pattern for reliable publishing
- Replay capability + Event Timeline UI (shows all Kafka events in order)
- Join two streams (`LoanApplicationSubmitted` + `FraudCheckCompleted` -> `ApplicationReadyForDecision`)

---

## 0) Prep / Structure

### 0.1 Repo layout

Add services:
- [x] `services/fraud-service/`
- [x] `services/notification-service/`

Add platform timeline service:
- [x] `services/event-ledger-service/` (recommended)

Add infra:
- [x] Update `infra/docker-compose.yml` to run all services + Kafka + Postgres
- [x] Add Kafka UI (`provectuslabs/kafka-ui` or Redpanda Console)

### 0.2 Common conventions

- [x] Topic naming:
  - `loan.applications.submitted`
  - `loan.fraud.completed`
  - `loan.applications.ready`
  - `loan.decisions.made`
  - `loan.notifications.sent`
  - DLT topics:
    - `loan.applications.submitted.dlt`
    - `loan.fraud.completed.dlt`
    - `loan.decisions.made.dlt`
    - `loan.notifications.sent.dlt`

- [x] Message key everywhere = `applicationId` (or `memberId` for member-specific topics)

---

## 1) Define Event Contracts (shared or duplicated)

Fast path: duplicate DTOs in each service; refactor later if needed.

- [x] In each service, create:
  - `events/LoanApplicationSubmitted.kt`
  - `events/FraudCheckCompleted.kt`
  - `events/ApplicationReadyForDecision.kt`
  - `events/LoanDecisionMade.kt`
  - `events/NotificationSent.kt`

Required fields (every event):
- `eventId: UUID`
- `occurredAt: Instant`
- `schemaVersion: Int`
- `eventType: String`
- `applicationId: UUID`

Payload examples:

### LoanApplicationSubmitted
- `memberId`
- `requestedAmountCents`
- `annualIncomeCents`
- `creditScore`
- `dtiBps`

### FraudCheckCompleted
- `applicationId`
- `result: PASS|FAIL|REVIEW`
- `riskScore: Int`
- `reasonCodes: List<String>`

### ApplicationReadyForDecision
- `applicationId`
- `fraudResult`
- original underwriting inputs (or references)

### NotificationSent
- `memberId`
- `applicationId`
- `channel: EMAIL|SMS`
- `template: String`
- `status: SENT|FAILED`

---

## 2) Outbox Pattern (reliable DB -> Kafka publish)

Implement first in `loan-origination-api`.

### 2.1 Schema

- [x] Add Flyway migration:
  - `services/loan-origination-api/.../db/migration/V2__create_outbox_events.sql`

Table `outbox_events`:
- `id UUID PK`
- `aggregate_id UUID`
- `aggregate_type TEXT`
- `event_type TEXT`
- `payload JSONB`
- `status TEXT` (`PENDING`, `PUBLISHED`, `FAILED`)
- `created_at TIMESTAMP`
- `published_at TIMESTAMP NULL`
- `attempt_count INT`
- `last_error TEXT NULL`

Indexes:
- `(status, created_at)`
- `(aggregate_id)`

### 2.2 Write path changes (transactional)

- [x] In `POST /applications`:
  - Begin transaction
  - Insert into `loan_applications`
  - Insert into `outbox_events`
  - Commit
  - Return response without direct synchronous publish

### 2.3 Outbox publisher job

- [x] Create `OutboxPublisher.kt` (run every 1s-2s)
  - Query top N `PENDING` rows by `created_at`
  - Publish by `event_type` topic mapping
  - Mark `PUBLISHED` on success
  - Increment `attempt_count` and set `last_error` on failure
  - Apply backoff and cap retries

### 2.4 Producer config

- [x] JSON serialization
- [x] Message key = `aggregate_id` (`applicationId`)

Deliverable:
- Submit while Kafka is down; event publishes later when Kafka is restored.

---

## 3) DLQ + Retry/Backoff (all consumers)

### 3.1 Spring Kafka pattern

For every `@KafkaListener`:
- [x] Retry 3 attempts (underwriting-worker reference)
- [x] Backoff 1s -> 2s -> 4s (underwriting-worker reference)
- [x] After retries, publish to `<originalTopic>.dlt` (underwriting-worker reference)

Implementation checklist:
- [x] `DefaultErrorHandler` (underwriting-worker reference)
- [x] `DeadLetterPublishingRecoverer` (underwriting-worker reference)
- [x] Preserve key + original metadata headers (underwriting-worker reference)

### 3.2 DLT consumers (optional)

- [x] Persist DLT events to `dead_letter_events` (underwriting-worker reference)

Suggested schema:
- `id UUID PK`
- `original_topic`
- `dlt_topic`
- `key`
- `payload`
- `error_message`
- `created_at`

Deliverable:
- Poison messages do not block consumer groups (validated for underwriting-worker; apply same pattern when other services add listeners).

---

## 4) Fraud Service (new microservice)

### 4.1 Project creation

- [x] Create `services/fraud-service`

Dependencies:
- Spring Web (optional)
- Spring Kafka
- Spring Data JPA
- Postgres driver
- Actuator

### 4.2 DB schema

- [x] `V1__create_fraud_checks.sql`

Table `fraud_checks`:
- `application_id UUID PK`
- `result TEXT`
- `risk_score INT`
- `reason_codes JSONB`
- `created_at TIMESTAMP`

Also:
- [x] `processed_events` for idempotency

### 4.3 Consume + idempotency + produce

- [x] `@KafkaListener(topics = "loan.applications.submitted")`

Flow:
1. Deserialize `LoanApplicationSubmitted`
2. Idempotency check on `eventId`
3. Compute fraud result
4. Persist `fraud_checks`
5. Publish `FraudCheckCompleted` to `loan.fraud.completed`

Demo fraud rules:
- FAIL if `creditScore < 550`
- REVIEW if `requestedAmountCents > 10_000_00` and `dtiBps > 4000`
- PASS otherwise

### 4.4 DLQ support

- [x] Apply retry/backoff + DLT pattern

Deliverable:
- Fraud completion events publish reliably.

---

## 5) Join Two Streams (Kafka Streams)

Join:
- A: `LoanApplicationSubmitted`
- B: `FraudCheckCompleted`

Output:
- `ApplicationReadyForDecision`

Recommended location:
- `services/application-joiner/`

### 5.1 Kafka Streams implementation

- [x] Add service/module with streams dependencies
- [x] Define JSON SerDes for event classes

Topology:
- [x] KStream `loan.applications.submitted` (key=`applicationId`)
- [x] KStream `loan.fraud.completed` (key=`applicationId`)
- [x] Join (KTable/windowed, 10-minute window)
- [x] Publish to `loan.applications.ready`

Edge cases:
- [x] Document: no output if fraud side never arrives
- [x] Add optional metrics for join misses

Deliverable:
- [x] Ready events emit only when both sides exist.

---

## 6) Underwriting changes (consume ready, not submitted)

- [x] Update underwriting consumer topic to `loan.applications.ready`

Flow:
1. Idempotency check on `eventId`
2. Compute decision
3. Persist in `loan_decisions`
4. Publish `LoanDecisionMade`

- [x] Apply retry/backoff + DLT pattern

Deliverable:
- Underwriting depends on origination + fraud output.

---

## 7) Notification Service (new microservice)

### 7.1 Project creation

- [x] Create `services/notification-service`

Dependencies:
- Spring Kafka
- Spring Data JPA + Postgres
- Actuator
- Spring Web (optional)

### 7.2 DB schema

- [x] `V1__create_notifications_and_processed_events.sql`

Table `notifications`:
- `id UUID PK`
- `member_id UUID`
- `application_id UUID`
- `channel TEXT`
- `template TEXT`
- `status TEXT`
- `created_at TIMESTAMP`

Also:
- [x] `processed_events` for idempotency

### 7.3 Kafka consumer

- [x] `@KafkaListener(topics = "loan.decisions.made")`

Flow:
1. Idempotency by `eventId`
2. Send notification (demo: persist + log)
3. Publish `NotificationSent` to `loan.notifications.sent`

### 7.4 DLQ support

- [x] Apply retry/backoff + DLT pattern

Deliverable:
- Reliable downstream fan-out consumer.

---

## 8) Replay Capability + Event Ledger

Requirement:
- Timeline UI shows all events in a deterministic order.

Kafka note:
- Ordering is per partition, not globally.

Recommended approach:
- Event ledger service persists consumed events with offsets and metadata.

### 8.1 Event Ledger Service

Create `services/event-ledger-service`:
- [x] Consume:
  - `loan.applications.submitted`
  - `loan.fraud.completed`
  - `loan.applications.ready`
  - `loan.decisions.made`
  - `loan.notifications.sent`
  - all `.dlt` topics

Persist `event_ledger`:
- `id UUID PK`
- `topic TEXT`
- `partition INT`
- `offset BIGINT`
- `key TEXT`
- `event_type TEXT`
- `event_id UUID`
- `occurred_at TIMESTAMP`
- `payload JSONB`
- `ingested_at TIMESTAMP`

Indexes:
- `(occurred_at)`
- unique `(topic, partition, offset)`

UI ordering:
- Primary: `occurred_at ASC`
- Tie-break: `topic ASC, partition ASC, offset ASC`

### 8.2 Replay API

- [x] `GET /events?afterCursor=...&limit=200`
- [x] `GET /events/stream` (SSE)
- [x] `POST /replay`
  - Input: `fromOccurredAt`, optional `topics`
  - Behavior: republish to `loan.replay.*` namespace

Deliverable:
- Timeline can load history and live updates independent of broker retention.

---

## 9) Frontend UI: Event Timeline

### 9.1 UI requirements

- [x] Show live scrolling event timeline
- [x] Filters: topic, eventType, applicationId
- [x] Replay from timestamp action

Data source:
- [x] Initial load: `GET /events`
- [x] Live updates: `GET /events/stream`
- [x] Replay action: `POST /replay`

### 9.2 Ordering

- [x] UI sorting follows ledger cursor ordering (not client-side naive timestamp sort)

Deliverable:
- End-to-end event story visible in one timeline.

---

## 10) Idempotency Everywhere

For DB-backed business consumers (fraud, underwriting, notification):
- [x] `processed_events(event_id PK, consumer, processed_at)`
- [x] Skip duplicates by `eventId`
- [x] Pair with DB uniqueness constraints on core invariants

Scope note:
- `application-joiner` and `event-ledger-service` remain intentionally out-of-scope for `processed_events` in this pass.
- `application-joiner` relies on stream semantics; `event-ledger-service` uses unique `(topic, partition, offset)` dedupe.

Deliverable:
- Safe behavior under duplicate delivery.

---

## 11) Acceptance Checklist

- [x] Submit application -> outbox row created -> event publishes when Kafka available
- [x] Fraud consumes submitted -> writes `fraud_checks` -> publishes `loan.fraud.completed`
- [x] Joiner emits `loan.applications.ready` only when both sides exist
- [x] Underwriting consumes ready -> writes decision -> publishes `loan.decisions.made`
- [x] Notification consumes decision -> writes notification -> publishes `loan.notifications.sent`
- [x] All consumers have retry/backoff + DLT (business consumers: fraud, underwriting, notification)
- [x] Event ledger records all events and DLT events
- [x] UI shows timeline in deterministic order and can replay

---

## 12) Suggested Implementation Order

1. Outbox in origination
2. Fraud service (consume + produce)
3. Retry/backoff + DLT pattern
4. Stream join
5. Underwriting consumes ready
6. Notification service
7. Event ledger
8. Replay + timeline UI


## Future:
- better and more thorough tests? 
- add a UI button for "Kafka publish fails"
- web browser client should actually receive a notification from the notification api service when the loan is accepted/rejected
