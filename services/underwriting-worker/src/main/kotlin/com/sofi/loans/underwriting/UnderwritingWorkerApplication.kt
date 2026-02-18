package com.sofi.loans.underwriting

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication

@SpringBootApplication
class UnderwritingWorkerApplication

fun main(args: Array<String>) {
    runApplication<UnderwritingWorkerApplication>(*args)
}
