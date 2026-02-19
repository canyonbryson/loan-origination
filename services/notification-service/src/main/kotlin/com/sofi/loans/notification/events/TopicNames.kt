package com.sofi.loans.notification.events

object TopicNames {
    const val APPLICATIONS_SUBMITTED = "loan.applications.submitted"
    const val FRAUD_COMPLETED = "loan.fraud.completed"
    const val APPLICATIONS_READY = "loan.applications.ready"
    const val DECISIONS_MADE = "loan.decisions.made"
    const val DECISIONS_MADE_DLT = "$DECISIONS_MADE.dlt"
    const val NOTIFICATIONS_SENT = "loan.notifications.sent"
    const val NOTIFICATIONS_SENT_DLT = "$NOTIFICATIONS_SENT.dlt"
}
