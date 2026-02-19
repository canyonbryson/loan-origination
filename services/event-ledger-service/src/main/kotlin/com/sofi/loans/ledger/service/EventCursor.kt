package com.sofi.loans.ledger.service

import java.time.Instant

data class EventCursor(
    val occurredAt: Instant,
    val topic: String,
    val partition: Int,
    val offset: Long,
)
