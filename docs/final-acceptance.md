# Final Acceptance Checklist — Full Platform

Use this checklist to validate the end-to-end SoFi Loans Mini-Platform extensions.

Automation helper:
- `scripts/acceptance-smoke.sh` validates outbox buffering and downstream propagation, including Kafka stop/start.

## A) Infrastructure

- [ ] `docker compose -f infra/docker-compose.yml up --build` starts Postgres + Kafka broker + Kafka UI
- [ ] All required service databases are created and reachable
- [ ] Topic auto-create or provisioning covers all primary + DLT topics

## B) Origination + Outbox

- [x] `POST /applications` persists `loan_applications`
- [x] `POST /applications` writes corresponding `outbox_events` row in same transaction
- [ ] With Kafka unavailable, request still succeeds and outbox remains `PENDING`
- [ ] After Kafka restore, outbox publisher delivers and marks row `PUBLISHED`

## C) Fraud Service

- [x] Fraud consumer processes `loan.applications.submitted`
- [x] Fraud result is persisted in `fraud_checks`
- [x] `loan.fraud.completed` event is produced with correct key (`applicationId`)

## D) Stream Join

- [x] Joiner correlates submitted + fraud events by `applicationId`
- [x] `loan.applications.ready` emits only when both inputs exist
- [x] Joiner keeps key as `applicationId` even when incoming key is blank/mismatched
- [x] Events outside 10-minute join window (plus 2-minute grace) do not emit `loan.applications.ready`
- [x] Join miss behavior is observable (log/metric)

## E) Underwriting

- [x] Underwriting consumes `loan.applications.ready` (not submitted)
- [x] Decision persists to `loan_decisions`
- [x] Fraud gate precedence is enforced (`FAIL -> DECLINED`, `REVIEW -> REVIEW`, `PASS -> rule-based`)
- [x] `loan.decisions.made` is published

## F) Notification

- [x] Notification service consumes `loan.decisions.made`
- [x] Notification record persists to `notifications`
- [x] `loan.notifications.sent` is published
- [x] Notification policy mapping is correct (`APPROVED -> LOAN_APPROVED/SENT`, `DECLINED -> LOAN_DECLINED/SENT`, `REVIEW -> LOAN_REVIEW/FAILED`)

## G) Reliability Controls

- [x] Every consumer has retry/backoff (1s, 2s, 4s) + DLT routing (business consumers: fraud, underwriting, notification)
- [x] Poison messages do not block consumer groups
- [x] Idempotency (`processed_events`) prevents duplicate side effects
- [x] Core invariants are protected by DB uniqueness constraints

## H) Event Ledger + Replay

- [x] Ledger ingests all primary and DLT topics
- [x] `event_ledger` enforces uniqueness by `(topic, partition, offset)`
- [x] `GET /events` returns cursor-ordered history
- [x] `GET /events/stream` provides live updates
- [x] `POST /replay` republishes historical events to replay namespace

## I) Event Timeline UI

- [x] UI loads initial history from ledger API
- [x] UI receives live events over SSE
- [x] UI filters by topic/eventType/applicationId
- [x] UI replay action triggers backend replay
- [x] UI ordering follows ledger cursor contract

## J) Quality Gates

- [x] `./gradlew test` passes
- [ ] All service modules build (`./gradlew build` or module `bootJar` tasks)
- [x] Docs (`README.md`, `ARCHITECTURE.md`, `docs/*`) match implemented behavior
