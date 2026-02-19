package com.sofi.loans.ledger.repository

import com.sofi.loans.ledger.domain.EventLedgerEntity
import com.sofi.loans.ledger.service.EventCursor
import jakarta.persistence.EntityManager
import jakarta.persistence.PersistenceContext
import jakarta.persistence.criteria.Predicate
import org.springframework.stereotype.Repository
import java.time.Instant
import java.util.UUID

@Repository
class EventLedgerRepositoryImpl : EventLedgerQueryRepository {
    @PersistenceContext
    private lateinit var entityManager: EntityManager

    override fun findEventsPage(
        afterCursor: EventCursor?,
        limit: Int,
        topic: String?,
        eventType: String?,
        applicationId: UUID?,
    ): List<EventLedgerEntity> {
        val cb = entityManager.criteriaBuilder
        val query = cb.createQuery(EventLedgerEntity::class.java)
        val root = query.from(EventLedgerEntity::class.java)

        val predicates = mutableListOf<Predicate>()
        if (!topic.isNullOrBlank()) {
            predicates += cb.equal(root.get<String>("topic"), topic)
        }
        if (!eventType.isNullOrBlank()) {
            predicates += cb.equal(root.get<String>("eventType"), eventType)
        }
        if (applicationId != null) {
            predicates += cb.equal(root.get<UUID>("applicationId"), applicationId)
        }
        if (afterCursor != null) {
            predicates += afterCursorPredicate(cb, root, afterCursor)
        }

        query.select(root)
            .where(*predicates.toTypedArray())
            .orderBy(
                cb.asc(root.get<Instant>("occurredAt")),
                cb.asc(root.get<String>("topic")),
                cb.asc(root.get<Int>("partition")),
                cb.asc(root.get<Long>("offset")),
            )

        return entityManager.createQuery(query)
            .setMaxResults(limit)
            .resultList
    }

    override fun findReplayCandidates(
        fromOccurredAt: Instant,
        topics: List<String>,
        replayPrefix: String,
    ): List<EventLedgerEntity> {
        if (topics.isEmpty()) {
            return emptyList()
        }

        val cb = entityManager.criteriaBuilder
        val query = cb.createQuery(EventLedgerEntity::class.java)
        val root = query.from(EventLedgerEntity::class.java)

        val predicates =
            listOf(
                cb.greaterThanOrEqualTo(root.get("occurredAt"), fromOccurredAt),
                root.get<String>("topic").`in`(topics),
                cb.notLike(root.get("topic"), "$replayPrefix%"),
            )

        query.select(root)
            .where(*predicates.toTypedArray())
            .orderBy(
                cb.asc(root.get<Instant>("occurredAt")),
                cb.asc(root.get<String>("topic")),
                cb.asc(root.get<Int>("partition")),
                cb.asc(root.get<Long>("offset")),
            )

        return entityManager.createQuery(query).resultList
    }

    override fun findLatestApplicationIdForReplay(submittedTopic: String): UUID? {
        val cb = entityManager.criteriaBuilder
        val query = cb.createQuery(EventLedgerEntity::class.java)
        val root = query.from(EventLedgerEntity::class.java)

        val predicates =
            listOf(
                cb.equal(root.get<String>("topic"), submittedTopic),
                cb.isNotNull(root.get<UUID>("applicationId")),
            )

        query.select(root)
            .where(*predicates.toTypedArray())
            .orderBy(
                cb.desc(root.get<Instant>("occurredAt")),
                cb.desc(root.get<Int>("partition")),
                cb.desc(root.get<Long>("offset")),
            )

        return entityManager.createQuery(query)
            .setMaxResults(1)
            .resultList
            .firstOrNull()
            ?.applicationId
    }

    override fun findReplayCandidatesForApplication(
        applicationId: UUID,
        topics: List<String>,
        replayPrefix: String,
    ): List<EventLedgerEntity> {
        if (topics.isEmpty()) {
            return emptyList()
        }

        val cb = entityManager.criteriaBuilder
        val query = cb.createQuery(EventLedgerEntity::class.java)
        val root = query.from(EventLedgerEntity::class.java)

        val predicates =
            listOf(
                cb.equal(root.get<UUID>("applicationId"), applicationId),
                root.get<String>("topic").`in`(topics),
                cb.notLike(root.get("topic"), "$replayPrefix%"),
            )

        query.select(root)
            .where(*predicates.toTypedArray())
            .orderBy(
                cb.asc(root.get<Instant>("occurredAt")),
                cb.asc(root.get<String>("topic")),
                cb.asc(root.get<Int>("partition")),
                cb.asc(root.get<Long>("offset")),
            )

        return entityManager.createQuery(query).resultList
    }

    private fun afterCursorPredicate(
        cb: jakarta.persistence.criteria.CriteriaBuilder,
        root: jakarta.persistence.criteria.Root<EventLedgerEntity>,
        cursor: EventCursor,
    ): Predicate {
        val occurredAt = root.get<Instant>("occurredAt")
        val topic = root.get<String>("topic")
        val partition = root.get<Int>("partition")
        val offset = root.get<Long>("offset")

        return cb.or(
            cb.greaterThan(occurredAt, cursor.occurredAt),
            cb.and(
                cb.equal(occurredAt, cursor.occurredAt),
                cb.greaterThan(topic, cursor.topic),
            ),
            cb.and(
                cb.equal(occurredAt, cursor.occurredAt),
                cb.equal(topic, cursor.topic),
                cb.greaterThan(partition, cursor.partition),
            ),
            cb.and(
                cb.equal(occurredAt, cursor.occurredAt),
                cb.equal(topic, cursor.topic),
                cb.equal(partition, cursor.partition),
                cb.greaterThan(offset, cursor.offset),
            ),
        )
    }
}
