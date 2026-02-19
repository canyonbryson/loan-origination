package com.sofi.loans.underwriting.events

object TopicNames {
    const val APPLICATIONS_SUBMITTED = "loan.applications.submitted"
    const val APPLICATIONS_SUBMITTED_DLT = "$APPLICATIONS_SUBMITTED.dlt"
    const val FRAUD_COMPLETED = "loan.fraud.completed"
    const val APPLICATIONS_READY = "loan.applications.ready"
    const val APPLICATIONS_READY_DLT = "$APPLICATIONS_READY.dlt"
    const val DECISIONS_MADE = "loan.decisions.made"
    const val NOTIFICATIONS_SENT = "loan.notifications.sent"
}
