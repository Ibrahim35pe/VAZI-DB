package io.vazi;

// UNTESTED-NO-TOOLCHAIN: written, never run (no Java toolchain here).

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.LocalDate;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class VaziClientTest {
    @Test
    void valueRoundTrip() {
        assertNull(Values.decode(Values.encode(null)));
        assertEquals(Boolean.TRUE, Values.decode(Values.encode(true)));
        assertEquals((short) -5, Values.decode(Values.encode((short) -5)));
        assertEquals(42, Values.decode(Values.encode(42)));
        assertEquals(-9007199254740993L, Values.decode(Values.encode(-9007199254740993L)));
        assertEquals(3.25, Values.decode(Values.encode(3.25)));
        assertEquals("مرحبا", Values.decode(Values.encode("مرحبا")));
        assertArrayEquals(new byte[]{1, 2, 3},
                (byte[]) Values.decode(Values.encode(new byte[]{1, 2, 3})));
        assertEquals(Values.Money.of(-1050, "USD"),
                Values.decode(Values.encode(Values.Money.of(-1050, "USD"))));
        assertEquals(new BigDecimal("123.45"),
                Values.decode(Values.encode(new BigDecimal("123.45"))));
        UUID u = UUID.fromString("550e8400-e29b-41d4-a716-446655440000");
        assertEquals(u, Values.decode(Values.encode(u)));
        assertEquals(new Values.Json("{\"a\":1}"),
                Values.decode(Values.encode(new Values.Json("{\"a\":1}"))));
        assertEquals(new Values.Percentage(1250),
                Values.decode(Values.encode(new Values.Percentage(1250))));
        assertEquals(LocalDate.of(2026, 12, 19),
                Values.decode(Values.encode(LocalDate.of(2026, 12, 19))));
        Values.Money big = new Values.Money(
                BigInteger.ONE.shiftLeft(100).negate(), "EGP");
        assertEquals(big, Values.decode(Values.encode(big)));
    }

    @Test
    void frameHeader() {
        byte[] frame = VaziClient.encodeFrame(9, new byte[8]);
        assertEquals("EVP1", new String(frame, 0, 4, java.nio.charset.StandardCharsets.US_ASCII));
        assertEquals(9, frame[5]);
    }

    /** Live conformance: VAZI_TEST_PORT + VAZI_PASSWORD with a server up. */
    @Test
    void liveConformance() throws Exception {
        String port = System.getenv("VAZI_TEST_PORT");
        if (port == null) {
            return; // skipped without a live server
        }
        VaziClient.ConnectOptions options = new VaziClient.ConnectOptions();
        options.port = Integer.parseInt(port);
        options.username = "admin";
        options.password = System.getenv("VAZI_PASSWORD");
        try (VaziClient client = VaziClient.connect(options)) {
            client.query("CREATE TABLE IF NOT EXISTS java_items "
                    + "(id BIGINT PRIMARY KEY, price MONEY(USD), note TEXT)");
            client.query("DELETE FROM java_items");
            try (VaziClient.PreparedStatement stmt =
                         client.prepare("INSERT INTO java_items VALUES (?, ?, ?)")) {
                stmt.execute(1L, Values.Money.of(1050, "USD"), null);
            }
            VaziClient.QueryResult res =
                    client.query("SELECT price, note FROM java_items WHERE id = ?", 1L);
            assertEquals(1, res.rows().size());
            assertEquals(Values.Money.of(1050, "USD"), res.rows().get(0).get(0));
            assertNull(res.rows().get(0).get(1));
            client.ping();
        }
    }
}
