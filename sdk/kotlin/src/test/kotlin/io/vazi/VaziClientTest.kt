package io.vazi

// UNTESTED-NO-TOOLCHAIN: written, never run (no Kotlin toolchain here).

import java.math.BigDecimal
import java.math.BigInteger
import java.time.LocalDate
import java.util.UUID
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue

class VaziClientTest {
    @Test
    fun valueRoundTrip() {
        assertNull(Values.decode(Values.encode(null)))
        assertEquals(true, Values.decode(Values.encode(true)))
        assertEquals((-5).toShort(), Values.decode(Values.encode((-5).toShort())))
        assertEquals(42, Values.decode(Values.encode(42)))
        assertEquals(-9007199254740993L, Values.decode(Values.encode(-9007199254740993L)))
        assertEquals(3.25, Values.decode(Values.encode(3.25)))
        assertEquals("مرحبا", Values.decode(Values.encode("مرحبا")))
        assertTrue(
            (Values.decode(Values.encode(byteArrayOf(1, 2, 3))) as ByteArray)
                .contentEquals(byteArrayOf(1, 2, 3))
        )
        assertEquals(Money.of(-1050, "USD"), Values.decode(Values.encode(Money.of(-1050, "USD"))))
        assertEquals(BigDecimal("123.45"), Values.decode(Values.encode(BigDecimal("123.45"))))
        val u = UUID.fromString("550e8400-e29b-41d4-a716-446655440000")
        assertEquals(u, Values.decode(Values.encode(u)))
        assertEquals(Percentage(1250), Values.decode(Values.encode(Percentage(1250))))
        assertEquals(
            LocalDate.of(2026, 12, 19),
            Values.decode(Values.encode(LocalDate.of(2026, 12, 19)))
        )
        val big = Money(BigInteger.ONE.shiftLeft(100).negate(), "EGP")
        assertEquals(big, Values.decode(Values.encode(big)))
    }

    /** Live conformance: VAZI_TEST_PORT + VAZI_PASSWORD with a server up. */
    @Test
    fun liveConformance() {
        val port = System.getenv("VAZI_TEST_PORT") ?: return
        VaziClient.connect(
            VaziClient.ConnectOptions(
                port = port.toInt(),
                username = "admin",
                password = System.getenv("VAZI_PASSWORD")
            )
        ).use { client ->
            client.query(
                "CREATE TABLE IF NOT EXISTS kotlin_items " +
                    "(id BIGINT PRIMARY KEY, price MONEY(USD), note TEXT)"
            )
            client.query("DELETE FROM kotlin_items")
            client.prepare("INSERT INTO kotlin_items VALUES (?, ?, ?)").use { stmt ->
                stmt.execute(1L, Money.of(1050, "USD"), null)
            }
            val res = client.query("SELECT price, note FROM kotlin_items WHERE id = ?", 1L)
            assertEquals(1, res.rows.size)
            assertEquals(Money.of(1050, "USD"), res.rows[0][0])
            assertNull(res.rows[0][1])
            client.ping()
        }
    }
}
