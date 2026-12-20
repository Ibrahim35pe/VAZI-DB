package com.vazi.jdbc;

// UNTESTED-NO-TOOLCHAIN: see EvpClient.java header. Source-complete,
// never compiled or run on the build machine (no Java toolchain).

import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.DriverPropertyInfo;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.util.Properties;
import java.util.logging.Logger;

/**
 * VAZI JDBC driver. URL: {@code jdbc:vazi://host:port/database}
 * with properties {@code user}, {@code password}, {@code revision}
 * (schema revision pin). Example:
 * {@code DriverManager.getConnection("jdbc:vazi://127.0.0.1:7654/mydb", "admin", pw)}
 */
public final class VaziDriver implements Driver {
    static {
        try {
            DriverManager.registerDriver(new VaziDriver());
        } catch (SQLException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    @Override
    public Connection connect(String url, Properties info) throws SQLException {
        if (!acceptsURL(url)) {
            return null;
        }
        // jdbc:vazi://host:port/database?revision=2
        String rest = url.substring("jdbc:vazi://".length());
        String query = "";
        int q = rest.indexOf('?');
        if (q >= 0) {
            query = rest.substring(q + 1);
            rest = rest.substring(0, q);
        }
        String hostPort = rest;
        String database = "";
        int slash = rest.indexOf('/');
        if (slash >= 0) {
            hostPort = rest.substring(0, slash);
            database = rest.substring(slash + 1);
        }
        String host = hostPort;
        int port = 7654;
        int colon = hostPort.lastIndexOf(':');
        if (colon >= 0) {
            host = hostPort.substring(0, colon);
            port = Integer.parseInt(hostPort.substring(colon + 1));
        }
        Properties props = new Properties();
        if (info != null) {
            props.putAll(info);
        }
        for (String pair : query.split("&")) {
            int eq = pair.indexOf('=');
            if (eq > 0) {
                props.setProperty(pair.substring(0, eq), pair.substring(eq + 1));
            }
        }
        Long revision = props.getProperty("revision") == null
                ? null : Long.parseLong(props.getProperty("revision"));
        EvpClient client = new EvpClient(host, port, database, revision,
                props.getProperty("user"), props.getProperty("password"));
        return new VaziConnection(client, url);
    }

    @Override
    public boolean acceptsURL(String url) {
        return url != null && url.startsWith("jdbc:vazi://");
    }

    @Override
    public DriverPropertyInfo[] getPropertyInfo(String url, Properties info) {
        DriverPropertyInfo user = new DriverPropertyInfo("user", null);
        user.description = "VAZI username";
        DriverPropertyInfo password = new DriverPropertyInfo("password", null);
        password.description = "VAZI password";
        DriverPropertyInfo revision = new DriverPropertyInfo("revision", null);
        revision.description = "Schema revision pin (optional)";
        return new DriverPropertyInfo[] { user, password, revision };
    }

    @Override public int getMajorVersion() { return 0; }
    @Override public int getMinorVersion() { return 1; }
    @Override public boolean jdbcCompliant() { return false; }

    @Override
    public Logger getParentLogger() throws SQLFeatureNotSupportedException {
        throw new SQLFeatureNotSupportedException("no parent logger");
    }
}
