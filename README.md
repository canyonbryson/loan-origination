# SoFi Loans Mini-Platform

Event-driven Kotlin + Spring Boot lending platform with Postgres, Kafka (Redpanda), reliability patterns, and an Event Timeline UI.

## Platform Scope

This project documents and implements a multi-service loan workflow with:
- Loan origination ingestion (REST + outbox)
- Fraud scoring microservice
- Stream join (`submitted` + `fraud.completed` -> `applications.ready`)
- Underwriting decisioning
- Notification fan-out
- Event ledger + replay APIs for timeline UX
- DLQ/retry/backoff and idempotency for DB-backed business consumers

## Service Topology

Core services:
- `services/loan-origination-api`
- `services/fraud-service`
- `services/application-joiner`
- `services/underwriting-worker`
- `services/notification-service`
- `services/event-ledger-service`

Frontend:
- `frontend/demo-ui` (Event Timeline UI)

Infra:
- `infra/docker-compose.yml` (Postgres, Redpanda, Console/UI)

## Event Topics

Primary topics:
- `loan.applications.submitted`
- `loan.fraud.completed`
- `loan.applications.ready`
- `loan.decisions.made`
- `loan.notifications.sent`

Dead-letter topics:
- `loan.applications.submitted.dlt`
- `loan.fraud.completed.dlt`
- `loan.decisions.made.dlt`
- `loan.notifications.sent.dlt`
- Any additional consumer topic follows `<originalTopic>.dlt`

Keying convention:
- Kafka key = `applicationId` (or `memberId` for member-centric streams)

## End-to-End Flow

1. Client submits `POST /applications`.
2. Origination writes `loan_applications` + `outbox_events` in one transaction.
3. Outbox publisher emits `LoanApplicationSubmitted`.
4. Fraud service consumes submitted events and emits `FraudCheckCompleted`.
5. Joiner combines submitted + fraud events and emits `ApplicationReadyForDecision`.
6. Underwriting consumes ready events, stores decision, emits `LoanDecisionMade`.
7. Notification service consumes decisions, stores send record, emits `NotificationSent`.
8. Event ledger captures platform events (+ DLT events) for replay and timeline UI.

## Reliability Patterns

- Outbox pattern for DB->Kafka reliability in origination
- Consumer idempotency via `processed_events(event_id, consumer)` for DB-backed business consumers
- Event-ledger dedupe via unique `(topic, partition, offset)`
- Retry/backoff: 3 attempts (1s, 2s, 4s)
- Dead-letter routing after retries (`DefaultErrorHandler` + `DeadLetterPublishingRecoverer`)
- Optional DLT persistence (`dead_letter_events`) for triage

## Event Timeline and Replay

Event ledger service APIs:
- `GET /events?afterCursor=...&limit=200&topic=...&eventType=...&applicationId=...`
- `GET /events/stream` (SSE live tail, supports the same optional filters)
- `POST /replay/latest` (republish latest submitted application events to `loan.replay.<originalTopic>`)
  - includes default primary topics and corresponding `.dlt` topics
- `POST /replay` (manual replay to `loan.replay.<originalTopic>`)
  - body: `fromOccurredAt` required, `topics` optional
  - default replay scope when topics omitted: primary topics only (excludes `.dlt`)

Timeline ordering contract:
- Primary sort: `occurred_at ASC`
- Tie-break: `topic ASC, partition ASC, offset ASC`

Demo UI:
- Tab 1: `Origination Flow` (submit + poll decision)
- Tab 2: `Event Timeline` (history, live SSE, filters, one-click latest replay, advanced replay)

## Local Run

Start full baseline stack (Postgres, Redpanda, Console, and all service skeletons):
```bash
make infra-up
```

Service endpoints:
- Origination: `http://localhost:8080/actuator/health`
- Underwriting: `http://localhost:8081/actuator/health`
- Fraud: `http://localhost:8082/actuator/health`
- Notification: `http://localhost:8083/actuator/health`
- Event ledger: `http://localhost:8084/actuator/health`
- Application joiner: Kafka Streams worker (no HTTP endpoint)
- Redpanda Console: `http://localhost:8085`

Run a service module:
```bash
./gradlew :<module-name>:bootRun
```

Existing shortcuts:
```bash
make run-origination
make run-underwriting
make run-fraud
make run-notification
make run-ledger
make run-joiner
make demo-ui
make acceptance-smoke
```

## Docs

- Architecture overview: `ARCHITECTURE.md`
- Detailed architecture: `docs/ARCHITECTURE.md`
- Tradeoffs: `docs/TRADEOFFS.md`
- Event conventions: `docs/EVENT_CONVENTIONS.md`
- Implementation plan: `TODO.md`
- Final acceptance checklist: `docs/final-acceptance.md`
