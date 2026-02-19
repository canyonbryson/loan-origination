package com.sofi.loans.notification.api

import com.sofi.loans.notification.domain.NotificationEntity
import org.springframework.stereotype.Component

@Component
class NotificationViewMapper {
    fun toResponse(entity: NotificationEntity): NotificationResponse {
        val outcome =
            when (entity.template) {
                "LOAN_APPROVED" -> "APPROVED"
                "LOAN_DECLINED" -> "DECLINED"
                "LOAN_REVIEW" -> "REVIEW"
                else -> "UNKNOWN"
            }

        val userMessage =
            when (outcome) {
                "APPROVED" -> "Your loan application was approved."
                "DECLINED" -> "Your loan application was declined."
                "REVIEW" -> "Your loan application requires manual review."
                else -> "Your loan notification is being processed."
            }

        return NotificationResponse(
            id = entity.id,
            applicationId = entity.applicationId,
            memberId = entity.memberId,
            channel = entity.channel,
            template = entity.template,
            status = entity.status,
            outcome = outcome,
            userMessage = userMessage,
            createdAt = entity.createdAt,
        )
    }
}
