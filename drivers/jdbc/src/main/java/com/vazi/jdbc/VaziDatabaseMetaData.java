package com.vazi.jdbc;

// UNTESTED-NO-TOOLCHAIN: see EvpClient.java header. Source-complete,
// never compiled or run on the build machine (no Java toolchain).

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

/**
 * DatabaseMetaData via a dynamic proxy: known answers are real
 * (product/driver names, URL, user, transaction support, getTables /
 * getColumns from live SQL), everything else returns the JDBC
 * "not supported" default for its return type (false/0/null) or an
 * empty ResultSet. This is honest: VAZI does not claim metadata it
 * does not have.
 */
final class VaziDatabaseMetaData implements InvocationHandler {
    private final VaziConnection connection;

    private VaziDatabaseMetaData(VaziConnection connection) {
        this.connection = connection;
    }

    static DatabaseMetaData create(VaziConnection connection) {
        return (DatabaseMetaData) Proxy.newProxyInstance(
                VaziDatabaseMetaData.class.getClassLoader(),
                new Class<?>[] { DatabaseMetaData.class },
                new VaziDatabaseMetaData(connection));
    }

    @Override
    public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
        switch (method.getName()) {
            case "getDatabaseProductName": return "Vazi DB";
            case "getDatabaseProductVersion": return "0.1.0";
            case "getDriverName": return "VAZI JDBC (UNTESTED-NO-TOOLCHAIN)";
            case "getDriverVersion": return "0.1.0";
            case "getDriverMajorVersion": return 0;
            case "getDriverMinorVersion": return 1;
            case "getURL": return connection.url();
            case "getUserName": return null;
            case "getConnection": return connection;
            case "supportsTransactions": return true;
            case "supportsBatchUpdates": return true;
            case "getDefaultTransactionIsolation": return Connection.TRANSACTION_READ_COMMITTED;
            case "supportsTransactionIsolationLevel": return true;
            case "supportsResultSetType":
                return args != null && args.length > 0
                        && Integer.valueOf(ResultSet.TYPE_FORWARD_ONLY).equals(args[0]);
            case "getIdentifierQuoteString": return "\"";
            case "getSQLKeywords": return "";
            case "getNumericFunctions": return "";
            case "getStringFunctions": return "";
            case "getSystemFunctions": return "";
            case "getTimeDateFunctions": return "";
            case "getSearchStringEscape": return "\\";
            case "getTables": return tables();
            case "getColumns": return columns(args != null && args.length > 2
                    ? (String) args[2] : null);
            case "unwrap":
                if (((Class<?>) args[0]).isInstance(proxy)) return proxy;
                throw new SQLException("not a wrapper");
            case "isWrapperFor":
                return ((Class<?>) args[0]).isInstance(proxy);
            case "toString": return "VaziDatabaseMetaData";
            default:
                Class<?> type = method.getReturnType();
                if (type == boolean.class) return false;
                if (type == int.class || type == long.class || type == short.class) return 0;
                if (ResultSet.class.isAssignableFrom(type)) return emptyResultSet();
                return null;
        }
    }

    private ResultSet emptyResultSet() {
        EvpClient.Result result = new EvpClient.Result();
        return new VaziResultSet(null, result);
    }

    private ResultSet tables() throws SQLException {
        EvpClient.Result live = connection.client.query("SHOW TABLES", new ArrayList<>());
        EvpClient.Result result = new EvpClient.Result();
        result.columns.addAll(java.util.Arrays.asList(
                "TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", "TABLE_TYPE", "REMARKS"));
        for (List<Object> row : live.rows) {
            List<Object> out = new ArrayList<>();
            out.add(connection.client.database);
            out.add(null);
            out.add(row.get(0));
            out.add("TABLE");
            out.add(null);
            result.rows.add(out);
        }
        return new VaziResultSet(null, result);
    }

    private ResultSet columns(String table) throws SQLException {
        EvpClient.Result result = new EvpClient.Result();
        result.columns.addAll(java.util.Arrays.asList(
                "TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", "COLUMN_NAME",
                "DATA_TYPE", "TYPE_NAME", "COLUMN_SIZE", "NULLABLE"));
        if (table == null) return new VaziResultSet(null, result);
        EvpClient.Result live = connection.client.query(
                "DESCRIBE " + table, new ArrayList<>());
        for (List<Object> row : live.rows) {
            List<Object> out = new ArrayList<>();
            out.add(connection.client.database);
            out.add(null);
            out.add(table);
            out.add(row.get(0)); // column
            out.add(java.sql.Types.OTHER);
            out.add(row.get(1)); // type
            out.add(null);
            out.add(Boolean.TRUE.equals(row.get(2))
                    ? DatabaseMetaData.columnNullable
                    : DatabaseMetaData.columnNoNulls);
            result.rows.add(out);
        }
        return new VaziResultSet(null, result);
    }
}
