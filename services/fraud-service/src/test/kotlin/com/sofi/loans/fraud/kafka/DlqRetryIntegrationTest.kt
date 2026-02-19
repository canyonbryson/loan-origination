package com.sofi.loans.fraud.kafka

import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.sofi.loans.fraud.domain.DeadLetterEventEntity
import com.sofi.loans.fraud.events.FraudCheckCompleted
import com.sofi.loans.fraud.events.LoanApplicationSubmitted
import com.sofi.loans.fraud.events.TopicNames
import com.sofi.loans.fraud.repository.DeadLetterEventRepository
import com.sofi.loans.fraud.repository.FraudCheckRepository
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
        "spring.datasource.url=jdbc:h2:mem:fraud-dlq;MODE=PostgreSQL;DB_CLOSE_DELAY=-1;DATABASE_TO_UPPER=false",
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
    topics = [TopicNames.APPLICATIONS_SUBMITTED, TopicNames.APPLICATIONS_SUBMITTED_DLT, TopicNames.FRAUD_COMPLETED],
    bootstrapServersProperty = "spring.kafka.bootstrap-servers",
)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
class DlqRetryIntegrationTest(
    @Autowired private val embeddedKafkaBroker: EmbeddedKafkaBroker,
    @Autowired private val fraudCheckRepository: FraudCheckRepository,
    @Autowired private val deadLetterEventRepository: DeadLetterEventRepository,
) {
    private val objectMapper = jacksonObjectMapper().findAndRegisterModules()

    @BeforeEach
    fun setUp() {
        fraudCheckRepository.deleteAll()
        deadLetterEventRepository.deleteAll()
    }

    @Test
    fun `malformed payload is routed to DLT and persisted`() {
        val dltConsumer = createConsumer(TopicNames.APPLICATIONS_SUBMITTED_DLT)
        val producer = createProducer()
        val key = UUID.randomUUID().toString()

        producer.send(TopicNames.APPLICATIONS_SUBMITTED, key, "{bad-json")
        producer.flush()

        val dltRecord = awaitRecord(dltConsumer)
        assertEquals(key, dltRecord.key())
        assertEquals(TopicNames.APPLICATIONS_SUBMITTED_DLT, dltRecord.topic())
        assertNotNull(dltRecord.headers().lastHeader(KafkaHeaders.DLT_ORIGINAL_TOPIC))
        assertNotNull(dltRecord.headers().lastHeader(KafkaHeaders.DLT_ORIGINAL_PARTITION))
        assertNotNull(dltRecord.headers().lastHeader(KafkaHeaders.DLT_ORIGINAL_OFFSET))
        assertNotNull(dltRecord.headers().lastHeader(KafkaHeaders.DLT_EXCEPTION_FQCN))
        assertNotNull(dltRecord.headers().lastHeader(KafkaHeaders.DLT_EXCEPTION_MESSAGE))

        val persisted = awaitPersistedDltEvent()
        assertEquals(TopicNames.APPLICATIONS_SUBMITTED, persisted.originalTopic)
        assertEquals(TopicNames.APPLICATIONS_SUBMITTED_DLT, persisted.dltTopic)
        assertEquals(key, persisted.recordKey)

        dltConsumer.close()
        producer.destroy()
    }

    @Test
    fun `poison message does not block subsequent valid message`() {
        val completedConsumer = createConsumer(TopicNames.FRAUD_COMPLETED)
        val producer = createProducer()
        val validEvent = validSubmittedEvent()

        producer.send(TopicNames.APPLICATIONS_SUBMITTED, UUID.randomUUID().toString(), "not-json")
        producer.send(
            TopicNames.APPLICATIONS_SUBMITTED,
            validEvent.applicationId.toString(),
            objectMapper.writeValueAsString(validEvent),
        )
        producer.flush()

        awaitCondition("expected one fraud check record") {
            fraudCheckRepository.count() == 1L
        }
        awaitCondition("expected one persisted dead-letter event") {
            deadLetterEventRepository.count() >= 1L
        }

        val completed = awaitRecord(completedConsumer)
        assertEquals(TopicNames.FRAUD_COMPLETED, completed.topic())
        assertEquals(validEvent.applicationId.toString(), completed.key())

        val completedEvent = objectMapper.readValue(completed.value(), FraudCheckCompleted::class.java)
        assertEquals(validEvent.applicationId, completedEvent.applicationId)

        completedConsumer.close()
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
                ConsumerConfig.GROUP_ID_CONFIG to "fraud-test-${topic}-${UUID.randomUUID()}",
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

    private fun awaitCondition(message: String, condition: () -> Boolean) {
        val started = System.currentTimeMillis()
        while (System.currentTimeMillis() - started < 15_000) {
            if (condition()) {
                return
            }
            Thread.sleep(100)
        }
        assertTrue(false, message)
    }

    private fun validSubmittedEvent(): LoanApplicationSubmitted =
        LoanApplicationSubmitted(
            eventId = UUID.randomUUID(),
            occurredAt = Instant.now(),
            schemaVersion = 1,
            eventType = "LoanApplicationSubmitted",
            applicationId = UUID.randomUUID(),
            memberId = UUID.randomUUID(),
            requestedAmountCents = 2_500_000,
            annualIncomeCents = 12_000_000,
            creditScore = 720,
            dtiBps = 2800,
        )
}
