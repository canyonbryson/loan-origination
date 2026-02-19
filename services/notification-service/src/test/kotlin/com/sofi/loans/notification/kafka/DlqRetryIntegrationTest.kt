package com.sofi.loans.notification.kafka

import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.sofi.loans.notification.domain.DeadLetterEventEntity
import com.sofi.loans.notification.events.LoanDecisionMade
import com.sofi.loans.notification.events.NotificationSent
import com.sofi.loans.notification.events.TopicNames
import com.sofi.loans.notification.repository.DeadLetterEventRepository
import com.sofi.loans.notification.repository.NotificationRepository
import com.sofi.loans.notification.testing.KafkaPublishFailureSimulator
import org.apache.kafka.clients.consumer.Consumer
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.kafka.common.serialization.StringSerializer
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.kafka.core.DefaultKafkaProducerFactory
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.support.KafkaHeaders
import org.springframework.kafka.test.EmbeddedKafkaBroker
import org.springframework.kafka.test.context.EmbeddedKafka
import org.springframework.test.annotation.DirtiesContext
import java.time.Duration
import java.time.Instant
import java.util.UUID

@SpringBootTest(
    properties = [
        "spring.flyway.enabled=false",
        "spring.datasource.url=jdbc:h2:mem:notification-dlq;MODE=PostgreSQL;DB_CLOSE_DELAY=-1;DATABASE_TO_UPPER=false",
        "spring.datasource.driver-class-name=org.h2.Driver",
        "spring.datasource.username=sa",
        "spring.datasource.password=",
        "spring.jpa.hibernate.ddl-auto=create-drop",
        "spring.kafka.consumer.auto-offset-reset=earliest",
        "app.kafka.retry.attempts=3",
        "app.kafka.retry.initial-backoff-ms=10",
        "app.kafka.retry.multiplier=2.0",
        "app.kafka.retry.max-backoff-ms=40",
    ],
)
@EmbeddedKafka(
    partitions = 1,
    topics = [TopicNames.DECISIONS_MADE, TopicNames.DECISIONS_MADE_DLT, TopicNames.NOTIFICATIONS_SENT],
    bootstrapServersProperty = "spring.kafka.bootstrap-servers",
)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
class DlqRetryIntegrationTest(
    @Autowired private val embeddedKafkaBroker: EmbeddedKafkaBroker,
    @Autowired private val notificationRepository: NotificationRepository,
    @Autowired private val deadLetterEventRepository: DeadLetterEventRepository,
    @Autowired private val kafkaPublishFailureSimulator: KafkaPublishFailureSimulator,
) {
    private val objectMapper = jacksonObjectMapper().findAndRegisterModules()

    @BeforeEach
    fun setUp() {
        notificationRepository.deleteAll()
        deadLetterEventRepository.deleteAll()
        kafkaPublishFailureSimulator.reset()
    }

    @Test
    fun `malformed payload is routed to DLT and persisted`() {
        val dltConsumer = createConsumer(TopicNames.DECISIONS_MADE_DLT)
        val producer = createProducer()
        val key = UUID.randomUUID().toString()

        producer.send(TopicNames.DECISIONS_MADE, key, "{bad-json")
        producer.flush()

        val dltRecord = awaitRecord(dltConsumer)
        assertEquals(key, dltRecord.key())
        assertEquals(TopicNames.DECISIONS_MADE_DLT, dltRecord.topic())
        assertNotNull(dltRecord.headers().lastHeader(KafkaHeaders.DLT_ORIGINAL_TOPIC))
        assertNotNull(dltRecord.headers().lastHeader(KafkaHeaders.DLT_ORIGINAL_PARTITION))
        assertNotNull(dltRecord.headers().lastHeader(KafkaHeaders.DLT_ORIGINAL_OFFSET))
        assertNotNull(dltRecord.headers().lastHeader(KafkaHeaders.DLT_EXCEPTION_FQCN))
        assertNotNull(dltRecord.headers().lastHeader(KafkaHeaders.DLT_EXCEPTION_MESSAGE))

        val persisted = awaitPersistedDltEvent()
        assertEquals(TopicNames.DECISIONS_MADE, persisted.originalTopic)
        assertEquals(TopicNames.DECISIONS_MADE_DLT, persisted.dltTopic)
        assertEquals(key, persisted.recordKey)

        dltConsumer.close()
        producer.destroy()
    }

    @Test
    fun `poison message does not block subsequent valid message`() {
        val notificationsConsumer = createConsumer(TopicNames.NOTIFICATIONS_SENT)
        val producer = createProducer()
        val validEvent = validDecisionEvent()

        producer.send(TopicNames.DECISIONS_MADE, UUID.randomUUID().toString(), "not-json")
        producer.send(
            TopicNames.DECISIONS_MADE,
            validEvent.applicationId.toString(),
            objectMapper.writeValueAsString(validEvent),
        )
        producer.flush()

        awaitCondition("expected one notification record") {
            notificationRepository.count() == 1L
        }
        awaitCondition("expected one persisted dead-letter event") {
            deadLetterEventRepository.count() >= 1L
        }

        val notificationRecord = awaitRecord(notificationsConsumer)
        assertEquals(TopicNames.NOTIFICATIONS_SENT, notificationRecord.topic())
        assertEquals(validEvent.applicationId.toString(), notificationRecord.key())

        val event = objectMapper.readValue(notificationRecord.value(), NotificationSent::class.java)
        assertEquals(validEvent.applicationId, event.applicationId)
        assertEquals(validEvent.memberId, event.memberId)
        assertEquals("EMAIL", event.channel)
        assertEquals("LOAN_APPROVED", event.template)
        assertEquals("SENT", event.status)

        notificationsConsumer.close()
        producer.destroy()
    }

    @Test
    fun `simulated publish failure routes to dlt and succeeds after reset and resend`() {
        val notificationsConsumer = createConsumer(TopicNames.NOTIFICATIONS_SENT)
        val dltConsumer = createConsumer(TopicNames.DECISIONS_MADE_DLT)
        val producer = createProducer()
        val event = validDecisionEvent()

        kafkaPublishFailureSimulator.arm(10)
        producer.send(
            TopicNames.DECISIONS_MADE,
            event.applicationId.toString(),
            objectMapper.writeValueAsString(event),
        )
        producer.flush()

        val dltRecord = awaitRecord(dltConsumer)
        assertEquals(TopicNames.DECISIONS_MADE_DLT, dltRecord.topic())
        assertEquals(event.applicationId.toString(), dltRecord.key())

        awaitCondition("expected no notifications persisted after simulated failure") {
            notificationRepository.count() == 0L
        }
        awaitCondition("expected one persisted dead-letter event after simulated failure") {
            deadLetterEventRepository.count() == 1L
        }

        kafkaPublishFailureSimulator.reset()
        producer.send(
            TopicNames.DECISIONS_MADE,
            event.applicationId.toString(),
            objectMapper.writeValueAsString(event),
        )
        producer.flush()

        awaitCondition("expected one notification row after resend") {
            notificationRepository.count() == 1L
        }

        val notificationRecord = awaitRecord(notificationsConsumer)
        assertEquals(TopicNames.NOTIFICATIONS_SENT, notificationRecord.topic())
        assertEquals(event.applicationId.toString(), notificationRecord.key())

        notificationsConsumer.close()
        dltConsumer.close()
        producer.destroy()
    }

    private fun createProducer(): KafkaTemplate<String, String> {
        val props =
            mutableMapOf<String, Any>(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG to embeddedKafkaBroker.brokersAsString,
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG to StringSerializer::class.java,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG to StringSerializer::class.java,
            )
        val producerFactory = DefaultKafkaProducerFactory<String, String>(props)
        return KafkaTemplate(producerFactory)
    }

    private fun createConsumer(topic: String): Consumer<String, String> {
        val props =
            mutableMapOf<String, Any>(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG to embeddedKafkaBroker.brokersAsString,
                ConsumerConfig.GROUP_ID_CONFIG to "notification-test-$topic-${UUID.randomUUID()}",
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG to "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG to StringDeserializer::class.java,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG to StringDeserializer::class.java,
            )
        val consumer = KafkaConsumer<String, String>(props)
        embeddedKafkaBroker.consumeFromAnEmbeddedTopic(consumer, topic)
        return consumer
    }

    private fun awaitRecord(consumer: Consumer<String, String>): ConsumerRecord<String, String> {
        val started = System.currentTimeMillis()
        while (System.currentTimeMillis() - started < 15_000) {
            val records = consumer.poll(Duration.ofMillis(300))
            if (!records.isEmpty) {
                return records.first()
            }
        }
        error("Timed out waiting for Kafka record")
    }

    private fun awaitPersistedDltEvent(): DeadLetterEventEntity {
        val started = System.currentTimeMillis()
        while (System.currentTimeMillis() - started < 15_000) {
            val saved = deadLetterEventRepository.findAll().firstOrNull()
            if (saved != null) {
                return saved
            }
            Thread.sleep(100)
        }
        error("Timed out waiting for persisted dead-letter event")
    }

    private fun awaitCondition(
        message: String,
        condition: () -> Boolean,
    ) {
        val started = System.currentTimeMillis()
        while (System.currentTimeMillis() - started < 15_000) {
            if (condition()) {
                return
            }
            Thread.sleep(100)
        }
        assertTrue(false, message)
    }

    private fun validDecisionEvent(): LoanDecisionMade =
        LoanDecisionMade(
            eventId = UUID.randomUUID(),
            occurredAt = Instant.now(),
            schemaVersion = 1,
            eventType = "LoanDecisionMade",
            applicationId = UUID.randomUUID(),
            memberId = UUID.randomUUID(),
            decision = "APPROVED",
            reasonCodes = listOf("CREDIT_OK"),
        )
}
