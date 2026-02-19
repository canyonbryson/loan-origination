package com.sofi.loans.origination.application

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.sofi.loans.origination.api.CreateApplicationRequest
import com.sofi.loans.origination.events.LoanApplicationSubmitted
import com.sofi.loans.origination.outbox.OutboxEventRepository
import com.sofi.loans.origination.outbox.OutboxStatus
import com.sofi.loans.origination.repository.LoanApplicationRepository
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest
import org.springframework.boot.test.context.TestConfiguration
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Import
import java.util.UUID

@DataJpaTest(
    properties = [
        "spring.flyway.enabled=false",
        "spring.jpa.hibernate.ddl-auto=create-drop",
    ],
)
@Import(ApplicationService::class, ApplicationServiceOutboxTest.Config::class)
class ApplicationServiceOutboxTest(
    @Autowired private val applicationService: ApplicationService,
    @Autowired private val loanApplicationRepository: LoanApplicationRepository,
    @Autowired private val outboxEventRepository: OutboxEventRepository,
    @Autowired private val objectMapper: ObjectMapper,
) {
    @Test
    fun `create application persists loan row and pending outbox event`() {
        val memberId = UUID.randomUUID()
        val response =
            applicationService.createApplication(
                CreateApplicationRequest(
                    memberId = memberId,
                    requestedAmountCents = 2_500_000,
                    annualIncomeCents = 12_000_000,
                    creditScore = 720,
                    dtiBps = 2800,
                ),
            )

        assertEquals(1L, loanApplicationRepository.count())
        assertEquals(1L, outboxEventRepository.count())

        val outbox = outboxEventRepository.findAll().single()
        assertEquals(response.applicationId, outbox.aggregateId)
        assertEquals("LoanApplication", outbox.aggregateType)
        assertEquals("LoanApplicationSubmitted", outbox.eventType)
        assertEquals(OutboxStatus.PENDING, outbox.status)
        assertEquals(0, outbox.attemptCount)
        assertEquals(null, outbox.publishedAt)
        assertEquals(null, outbox.lastError)

        val payload = objectMapper.treeToValue(outbox.payload, LoanApplicationSubmitted::class.java)
        assertEquals(response.applicationId, payload.applicationId)
        assertEquals(memberId, payload.memberId)
        assertNotNull(payload.eventId)
    }

    @TestConfiguration
    class Config {
        @Bean
        fun objectMapper(): ObjectMapper = jacksonObjectMapper().findAndRegisterModules()
    }
}
