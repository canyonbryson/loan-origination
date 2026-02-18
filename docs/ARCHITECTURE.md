# ARCHITECTURE.md — SoFi Loans Mini-Platform

## Overview

This platform consists of two Kotlin/Spring Boot services and local infra:
- `loan-origination-api`: REST + Postgres write model for applications + Kafka producer
- `underwriting-worker`: Kafka consumer + underwriting rules + Postgres decisions + Kafka producer
- Infra: Postgres + Redpanda (+ Redpanda Console)

## End-to-End Flow

1. Client calls `POST /applications` on `loan-origination-api`.
2. Origination service validates and stores `loan_applications`.
3. Origination publishes `LoanApplicationSubmitted` to topic `loan.applications.submitted`.
4. `underwriting-worker` consumes the event.
5. Worker enforces idempotency using `processed_events(event_id)`.
6. Worker evaluates rules and stores `loan_decisions`.
7. Worker publishes `LoanDecisionMade` to topic `loan.decisions.made`.
8. Client can read decisions via `GET /decisions/{applicationId}`.

## Service Boundaries

### loan-origination-api owns
- Ingestion validation and request contract
- Application persistence and status
- Submitted-event publication

### underwriting-worker owns
- Underwriting decision policy
- Idempotent event consumption
- Decision persistence and decision-event publication

## Data Model

### `loan_applications`
- `id` UUID PK
- `member_id` UUID
- `requested_amount_cents` BIGINT
- `annual_income_cents` BIGINT
- `credit_score` INT
- `dti_bps` INT
- `status` VARCHAR
- `created_at`, `updated_at`

### `loan_decisions`
- `id` UUID PK
- `application_id` UUID UNIQUE
- `decision` VARCHAR
- `reason_codes` JSONB
- `created_at`

### `processed_events`
- `event_id` UUID PK
- `consumer` VARCHAR
- `processed_at`

## Event Contracts

### Topic: `loan.applications.submitted`
- `eventId`
- `occurredAt`
- `schemaVersion`
- `applicationId`
- `memberId`
- `requestedAmountCents`
- `annualIncomeCents`
- `creditScore`
- `dtiBps`

### Topic: `loan.decisions.made`
- `eventId`
- `occurredAt`
- `schemaVersion`
- `applicationId`
- `decision`
- `reasonCodes`

## Reliability and Failure Handling

- At-least-once consumption is handled with `processed_events` idempotency tracking.
- `loan_decisions(application_id)` unique constraint enforces one decision per application.
- Worker listener uses retry and dead-letter publication to `loan.applications.submitted.dlt`.
- Outbox pattern is intentionally not implemented in v1 and documented as a next step.

## Operations

- Both services expose `/actuator/health` with readiness/liveness probes.
- Structured logs include `eventId`, `applicationId`, `decision`, and `durationMs` for main flows.
