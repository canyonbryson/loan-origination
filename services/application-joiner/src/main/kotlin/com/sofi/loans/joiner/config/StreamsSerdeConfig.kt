package com.sofi.loans.joiner.config

import com.fasterxml.jackson.databind.ObjectMapper
import com.sofi.loans.joiner.events.ApplicationReadyForDecision
import com.sofi.loans.joiner.events.FraudCheckCompleted
import com.sofi.loans.joiner.events.LoanApplicationSubmitted
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.kafka.support.serializer.JsonSerde

@Configuration
class StreamsSerdeConfig {
    @Bean
    fun loanApplicationSubmittedSerde(objectMapper: ObjectMapper): JsonSerde<LoanApplicationSubmitted> =
        jsonSerde(LoanApplicationSubmitted::class.java, objectMapper)

    @Bean
    fun fraudCheckCompletedSerde(objectMapper: ObjectMapper): JsonSerde<FraudCheckCompleted> =
        jsonSerde(FraudCheckCompleted::class.java, objectMapper)

    @Bean
    fun applicationReadyForDecisionSerde(objectMapper: ObjectMapper): JsonSerde<ApplicationReadyForDecision> =
        jsonSerde(ApplicationReadyForDecision::class.java, objectMapper)

    @Bean
    fun eventOccurredAtTimestampExtractor(objectMapper: ObjectMapper): EventOccurredAtTimestampExtractor =
        EventOccurredAtTimestampExtractor(objectMapper)

    private fun <T> jsonSerde(
        targetType: Class<T>,
        objectMapper: ObjectMapper,
    ): JsonSerde<T> =
        JsonSerde(targetType, objectMapper).apply {
            noTypeInfo()
            deserializer().addTrustedPackages("*")
        }
}
