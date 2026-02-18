package com.sofi.loans.underwriting.config

import com.sofi.loans.underwriting.events.LoanApplicationSubmitted
import com.sofi.loans.underwriting.events.LoanDecisionMade
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.kafka.common.serialization.StringSerializer
import org.springframework.boot.autoconfigure.kafka.KafkaProperties
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory
import org.springframework.kafka.annotation.EnableKafka
import org.springframework.kafka.core.ConsumerFactory
import org.springframework.kafka.core.DefaultKafkaConsumerFactory
import org.springframework.kafka.core.DefaultKafkaProducerFactory
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.core.ProducerFactory
import org.springframework.kafka.listener.DefaultErrorHandler
import org.springframework.kafka.support.serializer.JsonDeserializer
import org.springframework.kafka.support.serializer.JsonSerializer

@Configuration
@EnableKafka
class KafkaConfig(
    private val kafkaProperties: KafkaProperties,
) {
    @Bean
    fun loanApplicationConsumerFactory(): ConsumerFactory<String, LoanApplicationSubmitted> {
        val props = kafkaProperties.buildConsumerProperties(null).toMutableMap()
        props[ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG] = StringDeserializer::class.java
        props[ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG] = JsonDeserializer::class.java
        props[JsonDeserializer.TRUSTED_PACKAGES] = "*"
        props[JsonDeserializer.USE_TYPE_INFO_HEADERS] = false
        props[JsonDeserializer.VALUE_DEFAULT_TYPE] = LoanApplicationSubmitted::class.java.name
        return DefaultKafkaConsumerFactory(props)
    }

    @Bean
    fun loanApplicationKafkaListenerContainerFactory(
        underwritingErrorHandler: DefaultErrorHandler,
    ): ConcurrentKafkaListenerContainerFactory<String, LoanApplicationSubmitted> {
        val factory = ConcurrentKafkaListenerContainerFactory<String, LoanApplicationSubmitted>()
        factory.consumerFactory = loanApplicationConsumerFactory()
        factory.setCommonErrorHandler(underwritingErrorHandler)
        return factory
    }

    @Bean
    fun loanDecisionProducerFactory(): ProducerFactory<String, LoanDecisionMade> {
        val props = kafkaProperties.buildProducerProperties(null).toMutableMap()
        props[ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG] = StringSerializer::class.java
        props[ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG] = JsonSerializer::class.java
        props[JsonSerializer.ADD_TYPE_INFO_HEADERS] = false
        return DefaultKafkaProducerFactory(props)
    }

    @Bean
    fun loanDecisionKafkaTemplate(): KafkaTemplate<String, LoanDecisionMade> =
        KafkaTemplate(loanDecisionProducerFactory())
}
