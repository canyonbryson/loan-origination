package com.sofi.loans.origination

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication
import org.springframework.scheduling.annotation.EnableScheduling

@SpringBootApplication
@EnableScheduling
class LoanOriginationApiApplication

fun main(args: Array<String>) {
    runApplication<LoanOriginationApiApplication>(*args)
}
