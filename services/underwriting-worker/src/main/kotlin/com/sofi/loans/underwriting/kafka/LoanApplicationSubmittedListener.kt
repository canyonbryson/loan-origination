package com.sofi.loans.underwriting.kafka

import com.sofi.loans.underwriting.events.LoanApplicationSubmitted
import com.sofi.loans.underwriting.events.TopicNames
import com.sofi.loans.underwriting.service.UnderwritingService
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.stereotype.Component

@Component
class LoanApplicationSubmittedListener(
    private val underwritingService: UnderwritingService,
) {
    @KafkaListener(
        topics = [TopicNames.APPLICATIONS_SUBMITTED],
        containerFactory = "loanApplicationKafkaListenerContainerFactory",
    )
    fun onMessage(event: LoanApplicationSubmitted) {
        underwritingService.handleApplicationSubmitted(event)
    }
}
