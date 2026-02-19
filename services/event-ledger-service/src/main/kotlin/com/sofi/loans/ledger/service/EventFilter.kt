package com.sofi.loans.ledger.service

import com.sofi.loans.ledger.api.EventLedgerItem
import java.util.UUID

data class EventFilter(
    val topic: String?,
    val eventType: String?,
    val applicationId: UUID?,
) {
    fun matches(item: EventLedgerItem): Boolean {
        if (!topic.isNullOrBlank() && item.topic != topic) {
            return false
        }
        if (!eventType.isNullOrBlank() && item.eventType != eventType) {
            return false
        }
        if (applicationId != null && item.applicationId != applicationId) {
            return false
        }
        return true
    }
}
