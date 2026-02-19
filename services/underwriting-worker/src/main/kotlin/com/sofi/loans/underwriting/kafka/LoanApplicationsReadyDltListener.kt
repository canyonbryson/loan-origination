package com.sofi.loans.underwriting.kafka

import com.sofi.loans.underwriting.domain.DeadLetterEventEntity
import com.sofi.loans.underwriting.events.TopicNames
import com.sofi.loans.underwriting.repository.DeadLetterEventRepository
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.slf4j.LoggerFactory
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.kafka.support.KafkaHeaders
import org.springframework.stereotype.Component
import org.springframework.transaction.annotation.Transactional
import java.nio.ByteBuffer
import java.time.Instant
import java.util.UUID

@Component
class LoanApplicationsReadyDltListener(
    private val deadLetterEventRepository: DeadLetterEventRepository,
) {
    private val logger = LoggerFactory.getLogger(javaClass)

    @KafkaListener(
        topics = [TopicNames.APPLICATIONS_READY_DLT],
        containerFactory = "dltKafkaListenerContainerFactory",
        groupId = "underwriting-worker-dlt-v1",
    )
    @Transactional
    fun onMessage(record: ConsumerRecord<String, String>) {
        val originalTopic = headerAsString(record, KafkaHeaders.DLT_ORIGINAL_TOPIC) ?: record.topic()
        val originalPartition = headerAsInt(record, KafkaHeaders.DLT_ORIGINAL_PARTITION) ?: record.partition()
        val originalOffset = headerAsLong(record, KafkaHeaders.DLT_ORIGINAL_OFFSET) ?: record.offset()

        if (deadLetterEventRepository.existsByDltTopicAndPartitionAndOffset(record.topic(), originalPartition, originalOffset)) {
            logger.info(
                "Skipping duplicate DLT record dltTopic={} partition={} offset={}",
                record.topic(),
                originalPartition,
                originalOffset,
            )
            return
        }

        val exceptionType = headerAsString(record, KafkaHeaders.DLT_EXCEPTION_FQCN)
        val exceptionMessage = headerAsString(record, KafkaHeaders.DLT_EXCEPTION_MESSAGE)
        val combinedError =
            listOfNotNull(exceptionType, exceptionMessage)
                .joinToString(separator = ": ")
                .ifBlank { null }

        deadLetterEventRepository.save(
            DeadLetterEventEntity(
                id = UUID.randomUUID(),
                originalTopic = originalTopic,
                dltTopic = record.topic(),
                recordKey = record.key(),
                payload = record.value() ?: "",
                errorMessage = combinedError,
                partition = originalPartition,
                offset = originalOffset,
                createdAt = Instant.now(),
            ),
        )
    }

    private fun headerAsString(record: ConsumerRecord<String, String>, headerName: String): String? =
        record.headers().lastHeader(headerName)?.value()?.toString(Charsets.UTF_8)

    private fun headerAsInt(record: ConsumerRecord<String, String>, headerName: String): Int? {
        val value = record.headers().lastHeader(headerName)?.value() ?: return null
        return when (value.size) {
            Int.SIZE_BYTES -> ByteBuffer.wrap(value).int
            else -> value.toString(Charsets.UTF_8).toIntOrNull()
        }
    }

    private fun headerAsLong(record: ConsumerRecord<String, String>, headerName: String): Long? {
        val value = record.headers().lastHeader(headerName)?.value() ?: return null
        return when (value.size) {
            Long.SIZE_BYTES -> ByteBuffer.wrap(value).long
            else -> value.toString(Charsets.UTF_8).toLongOrNull()
        }
    }
}
