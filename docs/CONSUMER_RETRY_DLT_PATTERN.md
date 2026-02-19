# Consumer Retry + DLT Pattern

This document captures the service-level pattern used in active consumers and provides a checklist for remaining services.

## Baseline Pattern

Use Spring Kafka with:
- `DefaultErrorHandler`
- `DeadLetterPublishingRecoverer`
- Exponential backoff: `1s -> 2s -> 4s`
- Retry attempts: `3` (after initial delivery)
- DLT destination: `<originalTopic>.dlt`
- Preserved key and original metadata headers

## Configuration Conventions

Use `app.kafka.retry.*`:
- `attempts`
- `initial-backoff-ms`
- `multiplier`
- `max-backoff-ms`

Use `app.kafka.topics.dlt-suffix` for topic naming.

## Implemented References

`underwriting-worker`:
- `services/underwriting-worker/src/main/kotlin/com/sofi/loans/underwriting/config/KafkaErrorHandlingConfig.kt`
- `services/underwriting-worker/src/main/kotlin/com/sofi/loans/underwriting/config/KafkaConfig.kt`
- `services/underwriting-worker/src/main/kotlin/com/sofi/loans/underwriting/kafka/LoanApplicationsReadyDltListener.kt`
- `services/underwriting-worker/src/main/resources/db/migration/V2__create_dead_letter_events.sql`

`fraud-service`:
- `services/fraud-service/src/main/kotlin/com/sofi/loans/fraud/config/KafkaErrorHandlingConfig.kt`
- `services/fraud-service/src/main/kotlin/com/sofi/loans/fraud/config/KafkaConfig.kt`
- `services/fraud-service/src/main/kotlin/com/sofi/loans/fraud/kafka/LoanApplicationsSubmittedDltListener.kt`
- `services/fraud-service/src/main/resources/db/migration/V2__create_dead_letter_events.sql`

`notification-service`:
- `services/notification-service/src/main/kotlin/com/sofi/loans/notification/config/KafkaErrorHandlingConfig.kt`
- `services/notification-service/src/main/kotlin/com/sofi/loans/notification/config/KafkaConfig.kt`
- `services/notification-service/src/main/kotlin/com/sofi/loans/notification/kafka/LoanDecisionsMadeDltListener.kt`
- `services/notification-service/src/main/resources/db/migration/V2__create_dead_letter_events.sql`

## Optional DLT Persistence

`dead_letter_events` captures:
- original topic
- dlt topic
- key
- payload
- error message
- partition + offset
- created timestamp

## Rollout Checklist (per service)

Apply this checklist for:
- `event-ledger-service`

Checklist:
- Add service-local `KafkaErrorHandlingConfig` with exponential backoff and DLT recoverer.
- Wire each listener container factory with the shared `DefaultErrorHandler`.
- Route failures to `<topic>.dlt` and preserve key + headers.
- Add DLT topic constants in service `TopicNames`.
- Optional: add `dead_letter_events` migration/entity/repository and DLT listener.
- Add integration tests with malformed payload and non-blocking follow-up message.
- Verify that valid messages continue processing after poison-message retries.
