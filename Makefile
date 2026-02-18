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

.PHONY: infra-logs
infra-logs:
	$(DOCKER_COMPOSE) -f $(INFRA_COMPOSE_FILE) logs -f

.PHONY: run-origination
run-origination:
	./gradlew :loan-origination-api:bootRun

.PHONY: run-underwriting
run-underwriting:
	./gradlew :underwriting-worker:bootRun

.PHONY: demo
demo:
	scripts/demo.sh
