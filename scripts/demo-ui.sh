#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
COMPOSE_FILE="$ROOT_DIR/infra/docker-compose.yml"
FRONTEND_DIR="$ROOT_DIR/frontend/demo-ui"

ORIG_LOG="/tmp/loan-origination.log"
FRAUD_LOG="/tmp/fraud-service.log"
JOINER_LOG="/tmp/application-joiner.log"
WORKER_LOG="/tmp/underwriting-worker.log"
NOTIFICATION_LOG="/tmp/notification-service.log"
LEDGER_LOG="/tmp/event-ledger-service.log"
FRONTEND_LOG="/tmp/demo-ui.log"

terminate_pid_tree() {
  local pid="$1"
  if [ -n "$pid" ] && kill -0 "$pid" >/dev/null 2>&1; then
    pkill -TERM -P "$pid" >/dev/null 2>&1 || true
    kill "$pid" >/dev/null 2>&1 || true
  fi
}

cleanup() {
  terminate_pid_tree "${ORIG_PID:-}"
  terminate_pid_tree "${FRAUD_PID:-}"
  terminate_pid_tree "${JOINER_PID:-}"
  terminate_pid_tree "${WORKER_PID:-}"
  terminate_pid_tree "${NOTIFICATION_PID:-}"
  terminate_pid_tree "${LEDGER_PID:-}"
  terminate_pid_tree "${FRONTEND_PID:-}"
}
trap cleanup EXIT

wait_for_service() {
  local name="$1"
  local url="$2"
  local pid="$3"
  local log_file="$4"
  local retries="${5:-90}"

  for _ in $(seq 1 "$retries"); do
    if curl -fsS "$url" >/dev/null 2>&1; then
      return 0
    fi
    if ! kill -0 "$pid" >/dev/null 2>&1; then
      echo "$name failed to start (process exited before becoming healthy)." >&2
      echo "Recent logs from $log_file:" >&2
      tail -n 80 "$log_file" >&2 || true
      return 1
    fi
    sleep 1
  done

  echo "$name did not become healthy at $url within ${retries}s." >&2
  echo "Recent logs from $log_file:" >&2
  tail -n 80 "$log_file" >&2 || true
  return 1
}

wait_for_process() {
  local name="$1"
  local pid="$2"
  local log_file="$3"
  local retries="${4:-10}"

  for _ in $(seq 1 "$retries"); do
    if ! kill -0 "$pid" >/dev/null 2>&1; then
      echo "$name exited unexpectedly during startup." >&2
      echo "Recent logs from $log_file:" >&2
      tail -n 80 "$log_file" >&2 || true
      return 1
    fi
    sleep 1
  done

  return 0
}

assert_port_free() {
  local port="$1"
  if lsof -nP -iTCP:"$port" -sTCP:LISTEN >/dev/null 2>&1; then
    echo "Port $port is already in use:" >&2
    lsof -nP -iTCP:"$port" -sTCP:LISTEN >&2 || true
    echo "Stop existing processes before running demo-ui." >&2
    exit 1
  fi
}

assert_port_free 5173
assert_port_free 8080
assert_port_free 8081
assert_port_free 8082
assert_port_free 8083
assert_port_free 8084

echo "Starting infrastructure..."
docker compose -f "$COMPOSE_FILE" up -d postgres redpanda redpanda-console

echo "Starting loan-origination-api (logs: $ORIG_LOG)..."
SPRING_DATASOURCE_URL=jdbc:postgresql://localhost:5433/loan_origination \
SPRING_DATASOURCE_USERNAME=postgres \
SPRING_DATASOURCE_PASSWORD=postgres \
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 \
APP_TESTING_FAILURE_CONTROLS_ENABLED=true \
"$ROOT_DIR/gradlew" :loan-origination-api:bootRun > "$ORIG_LOG" 2>&1 &
ORIG_PID=$!

echo "Starting fraud-service (logs: $FRAUD_LOG)..."
SPRING_DATASOURCE_URL=jdbc:postgresql://localhost:5433/fraud \
SPRING_DATASOURCE_USERNAME=postgres \
SPRING_DATASOURCE_PASSWORD=postgres \
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 \
"$ROOT_DIR/gradlew" :fraud-service:bootRun > "$FRAUD_LOG" 2>&1 &
FRAUD_PID=$!

echo "Starting application-joiner (logs: $JOINER_LOG)..."
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 \
"$ROOT_DIR/gradlew" :application-joiner:bootRun > "$JOINER_LOG" 2>&1 &
JOINER_PID=$!

echo "Starting underwriting-worker (logs: $WORKER_LOG)..."
SPRING_DATASOURCE_URL=jdbc:postgresql://localhost:5433/underwriting \
SPRING_DATASOURCE_USERNAME=postgres \
SPRING_DATASOURCE_PASSWORD=postgres \
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 \
"$ROOT_DIR/gradlew" :underwriting-worker:bootRun > "$WORKER_LOG" 2>&1 &
WORKER_PID=$!

echo "Starting notification-service (logs: $NOTIFICATION_LOG)..."
SPRING_DATASOURCE_URL=jdbc:postgresql://localhost:5433/notification \
SPRING_DATASOURCE_USERNAME=postgres \
SPRING_DATASOURCE_PASSWORD=postgres \
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 \
APP_TESTING_FAILURE_CONTROLS_ENABLED=true \
"$ROOT_DIR/gradlew" :notification-service:bootRun > "$NOTIFICATION_LOG" 2>&1 &
NOTIFICATION_PID=$!

echo "Starting event-ledger-service (logs: $LEDGER_LOG)..."
SPRING_DATASOURCE_URL=jdbc:postgresql://localhost:5433/event_ledger \
SPRING_DATASOURCE_USERNAME=postgres \
SPRING_DATASOURCE_PASSWORD=postgres \
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 \
"$ROOT_DIR/gradlew" :event-ledger-service:bootRun > "$LEDGER_LOG" 2>&1 &
LEDGER_PID=$!

if [ ! -d "$FRONTEND_DIR/node_modules" ]; then
  echo "Installing frontend dependencies..."
  (cd "$FRONTEND_DIR" && npm install)
fi

echo "Starting frontend demo UI (logs: $FRONTEND_LOG)..."
(
  cd "$FRONTEND_DIR"
  exec npm run dev -- --host 0.0.0.0 --port 5173
) > "$FRONTEND_LOG" 2>&1 &
FRONTEND_PID=$!

echo "Waiting for services to become healthy..."
wait_for_service "loan-origination-api" "http://localhost:8080/actuator/health" "$ORIG_PID" "$ORIG_LOG"
wait_for_service "underwriting-worker" "http://localhost:8081/actuator/health" "$WORKER_PID" "$WORKER_LOG"
wait_for_service "fraud-service" "http://localhost:8082/actuator/health" "$FRAUD_PID" "$FRAUD_LOG"
wait_for_service "notification-service" "http://localhost:8083/actuator/health" "$NOTIFICATION_PID" "$NOTIFICATION_LOG"
wait_for_service "event-ledger-service" "http://localhost:8084/actuator/health" "$LEDGER_PID" "$LEDGER_LOG"
wait_for_process "application-joiner" "$JOINER_PID" "$JOINER_LOG"
wait_for_service "frontend demo UI" "http://localhost:5173" "$FRONTEND_PID" "$FRONTEND_LOG"

echo

echo "Demo stack is ready:"
echo "- UI: http://localhost:5173"
echo "- Origination API: http://localhost:8080"
echo "- Fraud API: http://localhost:8082"
echo "- Application Joiner: running (Kafka Streams, no HTTP endpoint)"
echo "- Underwriting API: http://localhost:8081"
echo "- Notification API: http://localhost:8083"
echo "- Event Ledger API: http://localhost:8084"
echo "- Origination Swagger: http://localhost:8080/swagger-ui/index.html"
echo "- Underwriting Swagger: http://localhost:8081/swagger-ui/index.html"
echo "- Notification Swagger: http://localhost:8083/swagger-ui/index.html"
echo "- Event Ledger Swagger: http://localhost:8084/swagger-ui/index.html"
echo "- Logs: $ORIG_LOG, $FRAUD_LOG, $JOINER_LOG, $WORKER_LOG, $NOTIFICATION_LOG, $LEDGER_LOG, $FRONTEND_LOG"
echo
echo "Press Ctrl+C to stop all started processes."

wait "$FRONTEND_PID"
