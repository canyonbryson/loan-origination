package com.sofi.loans.ledger.service

import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test
import java.time.Instant

class CursorCodecTest {
    private val codec = EventCursorCodec(jacksonObjectMapper().findAndRegisterModules())

    @Test
    fun `encodes and decodes cursor round-trip`() {
        val cursor =
            EventCursor(
                occurredAt = Instant.parse("2026-02-19T00:00:00Z"),
                topic = "loan.decisions.made",
                partition = 2,
                offset = 99,
            )

        val encoded = codec.encode(cursor)
        val decoded = codec.decode(encoded)

        assertEquals(cursor, decoded)
    }

    @Test
    fun `invalid cursor fails decode`() {
        assertThrows(IllegalArgumentException::class.java) {
            codec.decode("not-base64")
        }
    }
}
