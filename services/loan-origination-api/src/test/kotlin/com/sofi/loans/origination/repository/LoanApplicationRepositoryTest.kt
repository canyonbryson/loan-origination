package com.sofi.loans.origination.repository

import com.sofi.loans.origination.domain.ApplicationStatus
import com.sofi.loans.origination.domain.LoanApplicationEntity
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest
import java.time.Instant
import java.util.UUID

@DataJpaTest(
    properties = [
        "spring.flyway.enabled=false",
        "spring.jpa.hibernate.ddl-auto=create-drop",
    ],
)
class LoanApplicationRepositoryTest(
    @Autowired private val repository: LoanApplicationRepository,
) {
    @Test
    fun `saves and reads loan application`() {
        val entity =
            LoanApplicationEntity(
                id = UUID.randomUUID(),
                memberId = UUID.randomUUID(),
                requestedAmountCents = 2500000,
                annualIncomeCents = 12000000,
                creditScore = 720,
                dtiBps = 2800,
                status = ApplicationStatus.SUBMITTED,
                createdAt = Instant.now(),
                updatedAt = Instant.now(),
            )

        repository.saveAndFlush(entity)

        val loaded = repository.findById(entity.id)
        assertTrue(loaded.isPresent)
        assertEquals(entity.memberId, loaded.get().memberId)
        assertEquals(entity.status, loaded.get().status)
    }
}
