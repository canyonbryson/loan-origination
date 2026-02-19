package com.sofi.loans.ledger.service

interface ReplayPublisher {
    fun publish(
        topic: String,
        key: String?,
        payload: String,
    )
}
