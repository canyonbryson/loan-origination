package com.sofi.loans.underwriting.config

import com.sofi.loans.underwriting.events.TopicNames
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.header.internals.RecordHeaders
import org.apache.kafka.common.serialization.StringSerializer
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.autoconfigure.kafka.KafkaProperties
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.kafka.core.DefaultKafkaProducerFactory
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.listener.DefaultErrorHandler
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries

@Configuration
class KafkaErrorHandlingConfig(
    private val kafkaProperties: KafkaProperties,
    @Value("\${app.kafka.retry.attempts:3}")
    private val retryAttempts: Int,
    @Value("\${app.kafka.retry.initial-backoff-ms:1000}")
    private val initialBackoffMs: Long,
    @Value("\${app.kafka.retry.multiplier:2.0}")
    private val backoffMultiplier: Double,
    @Value("\${app.kafka.retry.max-backoff-ms:4000}")
    private val maxBackoffMs: Long,
    @Value("\${app.kafka.topics.dlt-suffix:.dlt}")
    private val dltSuffix: String,
) {
    @Bean
    fun dltKafkaTemplate(): KafkaTemplate<String, String> {
        val props = kafkaProperties.buildProducerProperties(null).toMutableMap()
        props[org.apache.kafka.clients.producer.ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG] = StringSerializer::class.java
        props[org.apache.kafka.clients.producer.ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG] = StringSerializer::class.java
        return KafkaTemplate(DefaultKafkaProducerFactory(props))
    }

    @Bean
    fun underwritingErrorHandler(dltKafkaTemplate: KafkaTemplate<String, String>): DefaultErrorHandler {
        val backoff =
            ExponentialBackOffWithMaxRetries(retryAttempts).apply {
                initialInterval = initialBackoffMs
                multiplier = backoffMultiplier
                maxInterval = maxBackoffMs
            }

        val recoverer =
            DeadLetterPublishingRecoverer(dltKafkaTemplate) { record: ConsumerRecord<*, *>, _ ->
                if (record.topic() == TopicNames.APPLICATIONS_READY) {
                    TopicPartition(TopicNames.APPLICATIONS_READY_DLT, record.partition())
                } else if (record.topic() == TopicNames.APPLICATIONS_SUBMITTED) {
                    TopicPartition(TopicNames.APPLICATIONS_SUBMITTED_DLT, record.partition())
                } else {
                    TopicPartition("${record.topic()}$dltSuffix", record.partition())
                }
            }
        recoverer.setAppendOriginalHeaders(true)
        recoverer.setStripPreviousExceptionHeaders(false)
        recoverer.addHeadersFunction { _, exception ->
            RecordHeaders().apply {
                add("x-exception-type", exception.javaClass.name.toByteArray())
                add("x-exception-message", (exception.message ?: "").toByteArray())
            }
        }

        return DefaultErrorHandler(recoverer, backoff).apply {
            setCommitRecovered(true)
            setAckAfterHandle(true)
        }
    }
}
