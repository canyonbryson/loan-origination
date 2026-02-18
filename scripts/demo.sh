#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
COMPOSE_FILE="$ROOT_DIR/infra/docker-compose.yml"

cleanup() {
  kill "${ORIG_PID:-}" "${WORKER_PID:-}" >/dev/null 2>&1 || true
}
trap cleanup EXIT

echo "Starting infrastructure..."
docker compose -f "$COMPOSE_FILE" up -d

echo "Starting loan-origination-api..."
SPRING_DATASOURCE_URL=jdbc:postgresql://localhost:5433/loan_origination \
SPRING_DATASOURCE_USERNAME=postgres \
SPRING_DATASOURCE_PASSWORD=postgres \
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 \
./gradlew :loan-origination-api:bootRun > /tmp/loan-origination.log 2>&1 &
ORIG_PID=$!

echo "Starting underwriting-worker..."
SPRING_DATASOURCE_URL=jdbc:postgresql://localhost:5433/underwriting \
SPRING_DATASOURCE_USERNAME=postgres \
SPRING_DATASOURCE_PASSWORD=postgres \
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 \
./gradlew :underwriting-worker:bootRun > /tmp/underwriting-worker.log 2>&1 &
WORKER_PID=$!

wait_for_http() {
  local url="$1"
  local retries=60
  local i
  for i in $(seq 1 "$retries"); do
    if curl -fsS "$url" >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  return 1
}

wait_for_http "http://localhost:8080/actuator/health"
wait_for_http "http://localhost:8081/actuator/health"

echo "Submitting application..."
CREATE_RESPONSE=$(curl -sS -X POST http://localhost:8080/applications \
  -H "Content-Type: application/json" \
  -d '{
    "memberId": "b3f2a2a4-3f9d-4e7e-8c3b-0b0f7b7a2a77",
    "requestedAmountCents": 2500000,
    "annualIncomeCents": 12000000,
    "creditScore": 720,
    "dtiBps": 2800
  }')

APPLICATION_ID=$(python3 -c 'import json,sys; print(json.load(sys.stdin)["applicationId"])' <<< "$CREATE_RESPONSE")
echo "Application ID: $APPLICATION_ID"

echo "Polling for decision..."
for _ in $(seq 1 30); do
  if DECISION_RESPONSE=$(curl -fsS "http://localhost:8081/decisions/$APPLICATION_ID" 2>/dev/null); then
    echo "Decision received:"
    echo "$DECISION_RESPONSE"
    exit 0
  fi
  sleep 1
done

echo "Decision not available yet. Check logs: /tmp/loan-origination.log /tmp/underwriting-worker.log"
exit 1
