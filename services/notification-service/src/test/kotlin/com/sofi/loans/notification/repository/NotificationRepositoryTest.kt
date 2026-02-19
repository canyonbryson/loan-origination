package com.sofi.loans.notification.repository

import com.sofi.loans.notification.domain.NotificationEntity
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
class NotificationRepositoryTest(
    @Autowired private val repository: NotificationRepository,
) {
    @Test
    fun `enforces unique application id`() {
        val applicationId = UUID.randomUUID()
        repository.saveAndFlush(
            NotificationEntity(
                id = UUID.randomUUID(),
                memberId = UUID.randomUUID(),
                applicationId = applicationId,
                channel = "EMAIL",
                template = "LOAN_APPROVED",
                status = "SENT",
                createdAt = Instant.now(),
            ),
        )

        assertThrows(DataIntegrityViolationException::class.java) {
            repository.saveAndFlush(
                NotificationEntity(
                    id = UUID.randomUUID(),
                    memberId = UUID.randomUUID(),
                    applicationId = applicationId,
                    channel = "EMAIL",
                    template = "LOAN_DECLINED",
                    status = "SENT",
                    createdAt = Instant.now(),
                ),
            )
        }
    }
}
