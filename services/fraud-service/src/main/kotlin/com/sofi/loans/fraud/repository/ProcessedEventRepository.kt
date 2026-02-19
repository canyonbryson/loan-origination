package com.sofi.loans.fraud.repository

import com.sofi.loans.fraud.domain.ProcessedEventEntity
import org.springframework.data.jpa.repository.JpaRepository
import java.util.UUID

interface ProcessedEventRepository : JpaRepository<ProcessedEventEntity, UUID>
