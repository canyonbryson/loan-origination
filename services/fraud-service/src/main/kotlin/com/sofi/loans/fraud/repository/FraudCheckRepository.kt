package com.sofi.loans.fraud.repository

import com.sofi.loans.fraud.domain.FraudCheckEntity
import org.springframework.data.jpa.repository.JpaRepository
import java.util.UUID

interface FraudCheckRepository : JpaRepository<FraudCheckEntity, UUID> {
    fun findByApplicationId(applicationId: UUID): FraudCheckEntity?
}
