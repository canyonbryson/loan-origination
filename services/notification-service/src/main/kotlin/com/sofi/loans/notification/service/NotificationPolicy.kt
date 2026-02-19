package com.sofi.loans.notification.service

import org.springframework.stereotype.Component

@Component
class NotificationPolicy {
    fun evaluate(decision: String): NotificationPlan =
        when (decision) {
            "APPROVED" -> NotificationPlan(template = "LOAN_APPROVED", status = "SENT")
            "DECLINED" -> NotificationPlan(template = "LOAN_DECLINED", status = "SENT")
            "REVIEW" -> NotificationPlan(template = "LOAN_REVIEW", status = "FAILED")
            else -> throw IllegalArgumentException("Unsupported decision: $decision")
        }
}

data class NotificationPlan(
    val template: String,
    val status: String,
)
