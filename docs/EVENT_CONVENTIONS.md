# Event Conventions

This document defines the shared event naming and keying conventions for the SoFi Loans mini-platform.

## Canonical Topics

Primary topics:
- `loan.applications.submitted`
- `loan.fraud.completed`
- `loan.applications.ready`
- `loan.decisions.made`
- `loan.notifications.sent`

Dead-letter topics:
- Use `<originalTopic>.dlt` for all DLTs.

Examples:
- `loan.applications.submitted.dlt`
- `loan.applications.ready.dlt`
- `loan.fraud.completed.dlt`
- `loan.decisions.made.dlt`
- `loan.notifications.sent.dlt`

## Message Key Rules

- Use `applicationId` as the Kafka key for application-scoped events.
- Use `memberId` only for explicitly member-scoped topics.
- Keep key choice stable per topic to preserve expected partition ordering.

## Canonical Event Types

- `LoanApplicationSubmitted`
- `FraudCheckCompleted`
- `ApplicationReadyForDecision`
- `LoanDecisionMade`
- `NotificationSent`

All event contracts include:
- `eventId`
- `occurredAt`
- `schemaVersion` (default `1`)
- `eventType` (default one of the canonical values above)
- `applicationId`

Payload contract notes:
- `LoanDecisionMade` includes `memberId` so downstream notification consumers remain fully event-driven.

## Service Configuration Convention

Each service keeps topic conventions under `app.kafka.topics.*` in `application.yml`:
- `applications-submitted`
- `fraud-completed`
- `applications-ready`
- `decisions-made`
- `notifications-sent`
- `dlt-suffix`

Each service keeps keying labels under `app.kafka.keying.*`:
- `application: applicationId`
- `member: memberId`
