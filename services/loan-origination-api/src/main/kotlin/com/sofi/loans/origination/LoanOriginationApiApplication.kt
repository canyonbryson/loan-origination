package com.sofi.loans.origination

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication

@SpringBootApplication
class LoanOriginationApiApplication

fun main(args: Array<String>) {
    runApplication<LoanOriginationApiApplication>(*args)
}
