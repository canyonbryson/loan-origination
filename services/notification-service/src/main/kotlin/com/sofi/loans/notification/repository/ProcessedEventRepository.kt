package com.sofi.loans.notification.repository

import com.sofi.loans.notification.domain.ProcessedEventEntity
import org.springframework.data.jpa.repository.JpaRepository
import java.util.UUID

interface ProcessedEventRepository : JpaRepository<ProcessedEventEntity, UUID>
