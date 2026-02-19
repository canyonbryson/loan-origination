package com.sofi.loans.ledger

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication
import org.springframework.scheduling.annotation.EnableScheduling

@SpringBootApplication
@EnableScheduling
class EventLedgerServiceApplication

fun main(args: Array<String>) {
    runApplication<EventLedgerServiceApplication>(*args)
}
