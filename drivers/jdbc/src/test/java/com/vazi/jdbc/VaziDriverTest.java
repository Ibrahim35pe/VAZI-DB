package com.vazi.jdbc;

// UNTESTED-NO-TOOLCHAIN: written, never run (no Java toolchain on the
// build machine). CI (docs/CI.md) compiles and runs this against a
// live vazi-server; until that first green run, treat it as unproven.

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import org.junit.jupiter.api.Test;

class VaziDriverTest {

    @Test
    void driverRegistersAndAcceptsVaziUrls() throws Exception {
        // ServiceLoader registration via META-INF/services/java.sql.Driver
        assertNotNull(DriverManager.getDriver("jdbc:vazi://127.0.0.1:7654/mydb"));
        VaziDriver driver = new VaziDriver();
        assertTrue(driver.acceptsURL("jdbc:vazi://127.0.0.1:7654/mydb"));
        assertEquals(0, driver.getMajorVersion());
        assertEquals(1, driver.getMinorVersion());
    }

    /** Live conformance: VAZI_TEST_PORT + VAZI_PASSWORD with a server up. */
    @Test
    void liveConformance() throws Exception {
        String port = System.getenv("VAZI_TEST_PORT");
        if (port == null) {
            return; // skipped without a live server
        }
        // No database path segment: HELLO "" = server default. A named
        // segment must equal the server database name (CI server: vazi-data),
        // else HELLO fails with VAZI-6002.
        String url = "jdbc:vazi://127.0.0.1:" + port;
        try (Connection conn = DriverManager.getConnection(
                url, "admin", System.getenv("VAZI_PASSWORD"))) {
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("CREATE TABLE IF NOT EXISTS jdbc_items "
                        + "(id BIGINT PRIMARY KEY, price MONEY(USD), note TEXT)");
                stmt.execute("DELETE FROM jdbc_items");
            }
            try (PreparedStatement ps = conn.prepareStatement(
                    "INSERT INTO jdbc_items VALUES (?, ?, ?)")) {
                ps.setLong(1, 1L);
                ps.setObject(2, VaziMoney.of(1050, "USD"));
                ps.setObject(3, null);
                ps.execute();
            }
            try (PreparedStatement ps = conn.prepareStatement(
                    "SELECT price, note FROM jdbc_items WHERE id = ?")) {
                ps.setLong(1, 1L);
                try (ResultSet rs = ps.executeQuery()) {
                    assertTrue(rs.next());
                    assertEquals(VaziMoney.of(1050, "USD"), rs.getObject(1));
                    assertNull(rs.getObject(2));
                }
            }
        }
    }
}
