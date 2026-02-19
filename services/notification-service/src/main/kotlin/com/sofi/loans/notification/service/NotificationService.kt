package com.sofi.loans.notification.service

import com.sofi.loans.notification.domain.NotificationEntity
import com.sofi.loans.notification.domain.ProcessedEventEntity
import com.sofi.loans.notification.events.LoanDecisionMade
import com.sofi.loans.notification.events.NotificationSent
import com.sofi.loans.notification.events.TopicNames
import com.sofi.loans.notification.repository.NotificationRepository
import com.sofi.loans.notification.repository.ProcessedEventRepository
import com.sofi.loans.notification.testing.KafkaPublishFailureSimulator
import org.slf4j.LoggerFactory
import org.springframework.context.ApplicationEventPublisher
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import java.time.Instant
import java.util.UUID

@Service
class NotificationService(
    private val notificationRepository: NotificationRepository,
    private val processedEventRepository: ProcessedEventRepository,
    private val notificationPolicy: NotificationPolicy,
    private val notificationSentKafkaTemplate: KafkaTemplate<String, NotificationSent>,
    private val kafkaPublishFailureSimulator: KafkaPublishFailureSimulator,
    private val applicationEventPublisher: ApplicationEventPublisher,
) {
    private val logger = LoggerFactory.getLogger(javaClass)

    @Transactional
    fun handleLoanDecision(event: LoanDecisionMade) {
        if (processedEventRepository.existsById(event.eventId)) {
            logger.info("Skipping duplicate event eventId={} applicationId={}", event.eventId, event.applicationId)
            return
        }

        if (notificationRepository.findByApplicationId(event.applicationId) != null) {
            processedEventRepository.save(
                ProcessedEventEntity(
                    eventId = event.eventId,
                    consumer = CONSUMER_NAME,
                    processedAt = Instant.now(),
                ),
            )
            logger.info(
                "Notification already exists, marking event as processed eventId={} applicationId={}",
                event.eventId,
                event.applicationId,
            )
            return
        }

        val started = System.currentTimeMillis()
        val now = Instant.now()
        val plan = notificationPolicy.evaluate(event.decision)

        val savedNotification =
            notificationRepository.save(
                NotificationEntity(
                    id = UUID.randomUUID(),
                    memberId = event.memberId,
                    applicationId = event.applicationId,
                    channel = CHANNEL_EMAIL,
                    template = plan.template,
                    status = plan.status,
                    createdAt = now,
                ),
            )

        processedEventRepository.save(
            ProcessedEventEntity(
                eventId = event.eventId,
                consumer = CONSUMER_NAME,
                processedAt = now,
            ),
        )

        val sentEvent =
            NotificationSent(
                eventId = UUID.randomUUID(),
                occurredAt = now,
                schemaVersion = 1,
                eventType = "NotificationSent",
                applicationId = event.applicationId,
                memberId = event.memberId,
                channel = CHANNEL_EMAIL,
                template = plan.template,
                status = plan.status,
            )

        kafkaPublishFailureSimulator.maybeFail("notification.sent")
        try {
            notificationSentKafkaTemplate.send(TopicNames.NOTIFICATIONS_SENT, event.applicationId.toString(), sentEvent).get()
        } catch (ex: InterruptedException) {
            Thread.currentThread().interrupt()
            throw ex
        }
        applicationEventPublisher.publishEvent(NotificationCreatedEvent(savedNotification))

        logger.info(
            "Notification emitted eventId={} applicationId={} template={} status={} durationMs={}",
            event.eventId,
            event.applicationId,
            plan.template,
            plan.status,
            System.currentTimeMillis() - started,
        )
    }

    companion object {
        private const val CONSUMER_NAME = "notification-service-v1"
        private const val CHANNEL_EMAIL = "EMAIL"
    }
}
