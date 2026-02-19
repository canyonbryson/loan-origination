#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
COMPOSE_FILE="$ROOT_DIR/infra/docker-compose.yml"
POSTGRES_CONTAINER="loan-postgres"
KAFKA_CONTAINER="loan-redpanda"

wait_for_http() {
  local url="$1"
  local retries="${2:-120}"

  for _ in $(seq 1 "$retries"); do
    if curl -fsS "$url" >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done

  echo "Timed out waiting for $url" >&2
  return 1
}

psql_query() {
  local database="$1"
  local sql="$2"
  docker exec -e PGPASSWORD=postgres "$POSTGRES_CONTAINER" \
    psql -U postgres -d "$database" -Atqc "$sql"
}

wait_for_sql_match() {
  local database="$1"
  local sql="$2"
  local expected="$3"
  local retries="${4:-120}"

  for _ in $(seq 1 "$retries"); do
    local value
    value="$(psql_query "$database" "$sql" | tr -d '[:space:]')"
    if [[ "$value" == "$expected" ]]; then
      return 0
    fi
    sleep 1
  done

  echo "Timed out waiting for SQL match in $database: $sql (expected: $expected)" >&2
  return 1
}

wait_for_sql_count_at_least() {
  local database="$1"
  local sql="$2"
  local min_count="$3"
  local retries="${4:-120}"

  for _ in $(seq 1 "$retries"); do
    local value
    value="$(psql_query "$database" "$sql" | tr -d '[:space:]')"
    if [[ -n "$value" ]] && [[ "$value" =~ ^[0-9]+$ ]] && (( value >= min_count )); then
      return 0
    fi
    sleep 1
  done

  echo "Timed out waiting for SQL count in $database: $sql (min: $min_count)" >&2
  return 1
}

create_application() {
  local member_id="$1"
  local response
  response="$(
    curl -sS -X POST "http://localhost:8080/applications" \
      -H "Content-Type: application/json" \
      -d "{
        \"memberId\": \"$member_id\",
        \"requestedAmountCents\": 2500000,
        \"annualIncomeCents\": 12000000,
        \"creditScore\": 720,
        \"dtiBps\": 2800
      }"
  )"

  python3 - "$response" <<'PY'
import json
import sys
payload = json.loads(sys.argv[1])
print(payload["applicationId"])
PY
}

compose_up_args=(-d)
if [[ "${SMOKE_BUILD_IMAGES:-false}" == "true" ]]; then
  compose_up_args+=(--build)
fi

echo "Bringing up platform stack..."
docker compose -f "$COMPOSE_FILE" up "${compose_up_args[@]}"

wait_for_http "http://localhost:8080/actuator/health"
wait_for_http "http://localhost:8081/actuator/health"
wait_for_http "http://localhost:8082/actuator/health"
wait_for_http "http://localhost:8083/actuator/health"
wait_for_http "http://localhost:8084/actuator/health"

member_id="$(python3 - <<'PY'
import uuid
print(uuid.uuid4())
PY
)"

echo "Stopping Kafka broker to validate outbox buffering..."
docker stop "$KAFKA_CONTAINER" >/dev/null

application_id="$(create_application "$member_id")"

echo "Created application while Kafka down: $application_id"

wait_for_sql_match \
  "loan_origination" \
  "SELECT status FROM outbox_events WHERE aggregate_id = '$application_id' ORDER BY created_at DESC LIMIT 1;" \
  "PENDING" \
  30

echo "Restarting Kafka broker..."
docker start "$KAFKA_CONTAINER" >/dev/null
wait_for_http "http://localhost:8085" 120

wait_for_sql_match \
  "loan_origination" \
  "SELECT status FROM outbox_events WHERE aggregate_id = '$application_id' ORDER BY created_at DESC LIMIT 1;" \
  "PUBLISHED" \
  180

wait_for_sql_count_at_least \
  "fraud" \
  "SELECT COUNT(*) FROM fraud_checks WHERE application_id = '$application_id';" \
  1 \
  120

wait_for_sql_count_at_least \
  "underwriting" \
  "SELECT COUNT(*) FROM loan_decisions WHERE application_id = '$application_id';" \
  1 \
  120

wait_for_sql_count_at_least \
  "notification" \
  "SELECT COUNT(*) FROM notifications WHERE application_id = '$application_id';" \
  1 \
  120

wait_for_sql_count_at_least \
  "event_ledger" \
  "SELECT COUNT(*) FROM event_ledger WHERE application_id = '$application_id' AND topic IN ('loan.applications.submitted','loan.fraud.completed','loan.applications.ready','loan.decisions.made','loan.notifications.sent');" \
  5 \
  180

notification_api_response="$(curl -fsS "http://localhost:8083/notifications/$application_id")"
python3 - "$notification_api_response" "$application_id" <<'PY'
import json
import sys
payload = json.loads(sys.argv[1])
application_id = sys.argv[2]
assert payload["applicationId"] == application_id
assert payload["outcome"] in {"APPROVED", "DECLINED", "REVIEW", "UNKNOWN"}
print("Notification API response verified.")
PY

echo "Arming notification publish failure mode..."
curl -fsS -X POST "http://localhost:8083/internal/test/failure-modes/kafka-publish" \
  -H "Content-Type: application/json" \
  -d '{"count":10}' >/dev/null

failure_member_id="$(python3 - <<'PY'
import uuid
print(uuid.uuid4())
PY
)"
failure_application_id="$(create_application "$failure_member_id")"
echo "Created application with failure mode armed: $failure_application_id"

wait_for_sql_count_at_least \
  "notification" \
  "SELECT COUNT(*) FROM dead_letter_events WHERE original_topic = 'loan.decisions.made';" \
  1 \
  180

wait_for_sql_match \
  "notification" \
  "SELECT COUNT(*) FROM notifications WHERE application_id = '$failure_application_id';" \
  "0" \
  180

echo "Resetting notification publish failure mode..."
curl -fsS -X DELETE "http://localhost:8083/internal/test/failure-modes/kafka-publish" >/dev/null

recovery_member_id="$(python3 - <<'PY'
import uuid
print(uuid.uuid4())
PY
)"
recovery_application_id="$(create_application "$recovery_member_id")"
echo "Created recovery application: $recovery_application_id"

wait_for_sql_count_at_least \
  "notification" \
  "SELECT COUNT(*) FROM notifications WHERE application_id = '$recovery_application_id';" \
  1 \
  180

echo "Acceptance smoke passed for application $application_id"
