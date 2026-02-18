# SoFi Loans Mini-Platform

Kotlin + Spring Boot multi-service backend demo with Postgres and Kafka-style eventing (Redpanda).

## Services

- `loan-origination-api` (`services/loan-origination-api`)
  - REST API: `POST /applications`, `GET /applications/{id}`
  - Persists applications and publishes `LoanApplicationSubmitted`
- `underwriting-worker` (`services/underwriting-worker`)
  - Kafka consumer for `loan.applications.submitted`
  - Applies underwriting rules, persists decisions, publishes `LoanDecisionMade`
  - Optional read API: `GET /decisions/{applicationId}`

## Local Infrastructure

`infra/docker-compose.yml` starts:
- Postgres (`5433`)
- Redpanda broker (`9092`)
- Redpanda Console (`8085`)

Databases created on startup:
- `loan_origination`
- `underwriting`

## Run

1. Start infra:
```bash
make infra-up
```

If you previously ran an older compose setup, reset the infra volume once:
```bash
make infra-down
docker volume rm infra_postgres_data || true
make infra-up
```

2. Start origination API:
```bash
make run-origination
```

3. Start underwriting worker (second terminal):
```bash
make run-underwriting
```

4. Submit an application:
```bash
curl -X POST http://localhost:8080/applications \
  -H "Content-Type: application/json" \
  -d '{
    "memberId": "b3f2a2a4-3f9d-4e7e-8c3b-0b0f7b7a2a77",
    "requestedAmountCents": 2500000,
    "annualIncomeCents": 12000000,
    "creditScore": 720,
    "dtiBps": 2800
  }'
```

5. Query the decision:
```bash
curl http://localhost:8081/decisions/<applicationId>
```

## Health

- Origination: `http://localhost:8080/actuator/health`
- Underwriting: `http://localhost:8081/actuator/health`

## Event Topics

- `loan.applications.submitted`
- `loan.decisions.made`
- DLT: `loan.applications.submitted.dlt`

## Tests

Run all tests:
```bash
make test
```

## Demo Script

One-command demo:
```bash
scripts/demo.sh
```

## Docs

- Architecture: `docs/ARCHITECTURE.md`
- Tradeoffs: `docs/TRADEOFFS.md`
