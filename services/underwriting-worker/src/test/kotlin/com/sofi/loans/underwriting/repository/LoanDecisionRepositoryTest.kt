package com.sofi.loans.underwriting.repository

import com.sofi.loans.underwriting.domain.LoanDecisionEntity
import com.sofi.loans.underwriting.domain.UnderwritingDecision
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest
import org.springframework.dao.DataIntegrityViolationException
import java.time.Instant
import java.util.UUID

@DataJpaTest(
    properties = [
        "spring.flyway.enabled=false",
        "spring.jpa.hibernate.ddl-auto=create-drop",
    ],
)
class LoanDecisionRepositoryTest(
    @Autowired private val repository: LoanDecisionRepository,
) {
    @Test
    fun `enforces unique application id`() {
        val applicationId = UUID.randomUUID()

        repository.saveAndFlush(
            LoanDecisionEntity(
                id = UUID.randomUUID(),
                applicationId = applicationId,
                decision = UnderwritingDecision.APPROVED,
                reasonCodes = listOf("CREDIT_OK", "DTI_OK"),
                createdAt = Instant.now(),
            ),
        )

        assertThrows(DataIntegrityViolationException::class.java) {
            repository.saveAndFlush(
                LoanDecisionEntity(
                    id = UUID.randomUUID(),
                    applicationId = applicationId,
                    decision = UnderwritingDecision.REVIEW,
                    reasonCodes = listOf("MANUAL_REVIEW"),
                    createdAt = Instant.now(),
                ),
            )
        }
    }
}
