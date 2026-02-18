package com.sofi.loans.underwriting.config

import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.StringSerializer
import org.springframework.boot.autoconfigure.kafka.KafkaProperties
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.kafka.core.DefaultKafkaProducerFactory
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.listener.DefaultErrorHandler
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer
import org.springframework.kafka.support.serializer.JsonSerializer
import org.springframework.util.backoff.FixedBackOff

@Configuration
class KafkaErrorHandlingConfig(
    private val kafkaProperties: KafkaProperties,
) {
    @Bean
    fun dltKafkaTemplate(): KafkaTemplate<String, Any> {
        val props = kafkaProperties.buildProducerProperties(null).toMutableMap()
        props[org.apache.kafka.clients.producer.ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG] = StringSerializer::class.java
        props[org.apache.kafka.clients.producer.ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG] = JsonSerializer::class.java
        props[JsonSerializer.ADD_TYPE_INFO_HEADERS] = false
        return KafkaTemplate(DefaultKafkaProducerFactory(props))
    }

    @Bean
    fun underwritingErrorHandler(dltKafkaTemplate: KafkaTemplate<String, Any>): DefaultErrorHandler {
        val recoverer =
            DeadLetterPublishingRecoverer(dltKafkaTemplate) { record: ConsumerRecord<*, *>, _ ->
                TopicPartition("${record.topic()}.dlt", record.partition())
            }

        return DefaultErrorHandler(recoverer, FixedBackOff(1000L, 3L))
    }
}
