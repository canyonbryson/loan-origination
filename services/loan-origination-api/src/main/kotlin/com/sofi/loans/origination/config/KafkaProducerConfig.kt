package com.sofi.loans.origination.config

import com.sofi.loans.origination.events.LoanApplicationSubmitted
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.common.serialization.StringSerializer
import org.springframework.boot.autoconfigure.kafka.KafkaProperties
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.kafka.core.DefaultKafkaProducerFactory
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.core.ProducerFactory
import org.springframework.kafka.support.serializer.JsonSerializer

@Configuration
class KafkaProducerConfig(
    private val kafkaProperties: KafkaProperties,
) {
    @Bean
    fun loanApplicationSubmittedProducerFactory(): ProducerFactory<String, LoanApplicationSubmitted> {
        val props = kafkaProperties.buildProducerProperties(null).toMutableMap()
        props[ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG] = StringSerializer::class.java
        props[ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG] = JsonSerializer::class.java
        props[JsonSerializer.ADD_TYPE_INFO_HEADERS] = false
        return DefaultKafkaProducerFactory(props)
    }

    @Bean
    fun loanApplicationSubmittedKafkaTemplate(): KafkaTemplate<String, LoanApplicationSubmitted> =
        KafkaTemplate(loanApplicationSubmittedProducerFactory())
}
