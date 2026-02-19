package com.sofi.loans.origination.outbox

enum class OutboxStatus {
    PENDING,
    PUBLISHED,
    FAILED,
}
