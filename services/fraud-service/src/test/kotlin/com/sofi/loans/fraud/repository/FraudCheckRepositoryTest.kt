package com.sofi.loans.fraud.repository

import com.sofi.loans.fraud.domain.FraudCheckEntity
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest
import org.springframework.dao.DataIntegrityViolationException
import org.springframework.jdbc.core.JdbcTemplate
import java.time.Instant
import java.util.UUID

@DataJpaTest(
    properties = [
        "spring.flyway.enabled=false",
        "spring.jpa.hibernate.ddl-auto=create-drop",
    ],
)
class FraudCheckRepositoryTest(
    @Autowired private val repository: FraudCheckRepository,
    @Autowired private val jdbcTemplate: JdbcTemplate,
) {
    @Test
    fun `enforces unique application id`() {
        val applicationId = UUID.randomUUID()
        repository.saveAndFlush(
            FraudCheckEntity(
                applicationId = applicationId,
                result = "PASS",
                riskScore = 100,
                reasonCodes = listOf("LOW_RISK"),
                createdAt = Instant.now(),
            ),
        )

        assertThrows(DataIntegrityViolationException::class.java) {
            jdbcTemplate.update(
                """
                INSERT INTO fraud_checks(application_id, result, risk_score, reason_codes, created_at)
                VALUES (?, ?, ?, ?, ?)
                """.trimIndent(),
                applicationId,
                "REVIEW",
                500,
                "[\"RECHECK\"]",
                Instant.now(),
            )
        }
    }
}
