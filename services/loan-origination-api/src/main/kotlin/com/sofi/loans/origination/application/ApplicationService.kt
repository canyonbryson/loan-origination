package com.sofi.loans.origination.application

import com.fasterxml.jackson.databind.ObjectMapper
import com.sofi.loans.origination.api.CreateApplicationRequest
import com.sofi.loans.origination.api.CreateApplicationResponse
import com.sofi.loans.origination.api.LoanApplicationResponse
import com.sofi.loans.origination.domain.ApplicationStatus
import com.sofi.loans.origination.domain.LoanApplicationEntity
import com.sofi.loans.origination.events.LoanApplicationSubmitted
import com.sofi.loans.origination.exception.ApplicationNotFoundException
import com.sofi.loans.origination.outbox.OutboxEventEntity
import com.sofi.loans.origination.outbox.OutboxEventRepository
import com.sofi.loans.origination.outbox.OutboxStatus
import com.sofi.loans.origination.repository.LoanApplicationRepository
import org.slf4j.LoggerFactory
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import java.time.Instant
import java.util.UUID

@Service
class ApplicationService(
    private val loanApplicationRepository: LoanApplicationRepository,
    private val outboxEventRepository: OutboxEventRepository,
    private val objectMapper: ObjectMapper,
) {
    private val logger = LoggerFactory.getLogger(javaClass)

    @Transactional
    fun createApplication(request: CreateApplicationRequest): CreateApplicationResponse {
        val started = System.currentTimeMillis()
        val memberId = request.memberId ?: throw IllegalArgumentException("memberId is required")
        val applicationId = UUID.randomUUID()
        val now = Instant.now()

        val application =
            LoanApplicationEntity(
                id = applicationId,
                memberId = memberId,
                requestedAmountCents = request.requestedAmountCents,
                annualIncomeCents = request.annualIncomeCents,
                creditScore = request.creditScore,
                dtiBps = request.dtiBps,
                status = ApplicationStatus.SUBMITTED,
                createdAt = now,
                updatedAt = now,
            )

        loanApplicationRepository.save(application)

        val event =
            LoanApplicationSubmitted(
                eventId = UUID.randomUUID(),
                occurredAt = now,
                schemaVersion = 1,
                eventType = "LoanApplicationSubmitted",
                applicationId = application.id,
                memberId = application.memberId,
                requestedAmountCents = application.requestedAmountCents,
                annualIncomeCents = application.annualIncomeCents,
                creditScore = application.creditScore,
                dtiBps = application.dtiBps,
            )

        outboxEventRepository.save(
            OutboxEventEntity(
                id = UUID.randomUUID(),
                aggregateId = application.id,
                aggregateType = AGGREGATE_TYPE_LOAN_APPLICATION,
                eventType = event.eventType,
                payload = objectMapper.valueToTree(event),
                status = OutboxStatus.PENDING,
                createdAt = now,
            ),
        )
        logger.info(
            "Application accepted eventId={} applicationId={} outboxStatus={} durationMs={}",
            event.eventId,
            application.id,
            OutboxStatus.PENDING,
            System.currentTimeMillis() - started,
        )

        return CreateApplicationResponse(
            applicationId = application.id,
            status = application.status,
        )
    }

    @Transactional(readOnly = true)
    fun getApplication(applicationId: UUID): LoanApplicationResponse {
        val application =
            loanApplicationRepository.findById(applicationId).orElseThrow {
                ApplicationNotFoundException("Application $applicationId was not found")
            }

        return LoanApplicationResponse(
            applicationId = application.id,
            memberId = application.memberId,
            requestedAmountCents = application.requestedAmountCents,
            annualIncomeCents = application.annualIncomeCents,
            creditScore = application.creditScore,
            dtiBps = application.dtiBps,
            status = application.status,
            createdAt = application.createdAt,
            updatedAt = application.updatedAt,
        )
    }

    companion object {
        private const val AGGREGATE_TYPE_LOAN_APPLICATION = "LoanApplication"
    }
}
