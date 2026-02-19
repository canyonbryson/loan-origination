# Platform Quickstart

This repository is a multi-service Kotlin + Spring Boot platform for an event-driven lending workflow.

## Prerequisites

- JDK 21
- Docker Desktop (or Docker Engine)
- Make
- Node.js 20+ (for `frontend/demo-ui`)

## Core Layout

- `services/loan-origination-api`
- `services/fraud-service`
- `services/application-joiner`
- `services/underwriting-worker`
- `services/notification-service`
- `services/event-ledger-service`
- `frontend/demo-ui`
- `infra/docker-compose.yml`

## Run Infra

```bash
make infra-up
```

Infra includes Postgres + Redpanda + Console/UI.

## Run Services

```bash
./gradlew :<module-name>:bootRun
```

Existing convenience targets:
```bash
make run-origination
make run-underwriting
```

## Run UI

```bash
make demo-ui
```

## Primary Flow

1. Submit application (`loan-origination-api`)
2. Fraud check (`fraud-service`)
3. Stream join to ready event (`application-joiner`)
4. Underwriting decision (`underwriting-worker`)
5. Notification fan-out (`notification-service`)
6. Timeline and replay (`event-ledger-service` + UI)

## Documentation Index

- `README.md`
- `ARCHITECTURE.md`
- `docs/ARCHITECTURE.md`
- `docs/TRADEOFFS.md`
- `TODO.md`
- `docs/final-acceptance.md`
