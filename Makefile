DOCKER_COMPOSE = docker compose
INFRA_COMPOSE_FILE = infra/docker-compose.yml

.PHONY: build
build:
	./gradlew build

.PHONY: test
test:
	./gradlew test

.PHONY: lint
lint:
	./gradlew ktlintCheck

.PHONY: format
format:
	./gradlew ktlintFormat

.PHONY: clean
clean:
	./gradlew clean

.PHONY: infra-up
infra-up:
	$(DOCKER_COMPOSE) -f $(INFRA_COMPOSE_FILE) up -d

.PHONY: infra-down
infra-down:
	$(DOCKER_COMPOSE) -f $(INFRA_COMPOSE_FILE) down

.PHONY: infra-reset
infra-reset:
	$(DOCKER_COMPOSE) -f $(INFRA_COMPOSE_FILE) down -v

.PHONY: infra-logs
infra-logs:
	$(DOCKER_COMPOSE) -f $(INFRA_COMPOSE_FILE) logs -f

.PHONY: run-origination
run-origination:
	SPRING_DATASOURCE_URL=jdbc:postgresql://localhost:5433/loan_origination \
	SPRING_DATASOURCE_USERNAME=postgres \
	SPRING_DATASOURCE_PASSWORD=postgres \
	KAFKA_BOOTSTRAP_SERVERS=localhost:9092 \
	./gradlew :loan-origination-api:bootRun

.PHONY: run-underwriting
run-underwriting:
	SPRING_DATASOURCE_URL=jdbc:postgresql://localhost:5433/underwriting \
	SPRING_DATASOURCE_USERNAME=postgres \
	SPRING_DATASOURCE_PASSWORD=postgres \
	KAFKA_BOOTSTRAP_SERVERS=localhost:9092 \
	./gradlew :underwriting-worker:bootRun

.PHONY: run-fraud
run-fraud:
	SPRING_DATASOURCE_URL=jdbc:postgresql://localhost:5433/fraud \
	SPRING_DATASOURCE_USERNAME=postgres \
	SPRING_DATASOURCE_PASSWORD=postgres \
	KAFKA_BOOTSTRAP_SERVERS=localhost:9092 \
	./gradlew :fraud-service:bootRun

.PHONY: run-notification
run-notification:
	SPRING_DATASOURCE_URL=jdbc:postgresql://localhost:5433/notification \
	SPRING_DATASOURCE_USERNAME=postgres \
	SPRING_DATASOURCE_PASSWORD=postgres \
	KAFKA_BOOTSTRAP_SERVERS=localhost:9092 \
	./gradlew :notification-service:bootRun

.PHONY: run-ledger
run-ledger:
	SPRING_DATASOURCE_URL=jdbc:postgresql://localhost:5433/event_ledger \
	SPRING_DATASOURCE_USERNAME=postgres \
	SPRING_DATASOURCE_PASSWORD=postgres \
	KAFKA_BOOTSTRAP_SERVERS=localhost:9092 \
	./gradlew :event-ledger-service:bootRun

.PHONY: run-joiner
run-joiner:
	KAFKA_BOOTSTRAP_SERVERS=localhost:9092 \
	./gradlew :application-joiner:bootRun

.PHONY: demo
demo:
	scripts/demo.sh

.PHONY: demo-ui
demo-ui:
	scripts/demo-ui.sh

.PHONY: acceptance-smoke
acceptance-smoke:
	scripts/acceptance-smoke.sh
