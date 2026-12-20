package com.vazi.jdbc;

// UNTESTED-NO-TOOLCHAIN: see EvpClient.java header. Source-complete,
// never compiled or run on the build machine (no Java toolchain).

import java.math.BigDecimal;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Types;
import java.util.List;
import java.util.UUID;

/** ResultSetMetaData inferred from column names + first non-null
 * value per column (VZP results carry names, not declared types). */
public final class VaziResultSetMetaData implements ResultSetMetaData {
    private final EvpClient.Result result;

    VaziResultSetMetaData(EvpClient.Result result) {
        this.result = result;
    }

    private Object sample(int column) {
        for (List<Object> row : result.rows) {
            Object value = row.get(column - 1);
            if (value != null) return value;
        }
        return null;
    }

    @Override public int getColumnCount() { return result.columns.size(); }
    @Override public boolean isAutoIncrement(int column) { return false; }
    @Override public boolean isCaseSensitive(int column) { return true; }
    @Override public boolean isSearchable(int column) { return true; }
    @Override public boolean isCurrency(int column) { return sample(column) instanceof VaziMoney; }
    @Override public int isNullable(int column) { return columnNullableUnknown; }
    @Override public boolean isSigned(int column) { return true; }
    @Override public int getColumnDisplaySize(int column) { return 32; }
    @Override public String getColumnLabel(int column) { return result.columns.get(column - 1); }
    @Override public String getColumnName(int column) { return result.columns.get(column - 1); }
    @Override public String getSchemaName(int column) { return ""; }
    @Override public int getPrecision(int column) { return 0; }
    @Override public int getScale(int column) { return 0; }
    @Override public String getTableName(int column) { return ""; }
    @Override public String getCatalogName(int column) { return ""; }
    @Override public int getColumnType(int column) {
        Object value = sample(column);
        if (value instanceof Boolean) return Types.BOOLEAN;
        if (value instanceof Short) return Types.SMALLINT;
        if (value instanceof Integer) return Types.INTEGER;
        if (value instanceof Long) return Types.BIGINT;
        if (value instanceof Double) return Types.DOUBLE;
        if (value instanceof BigDecimal) return Types.DECIMAL;
        if (value instanceof byte[]) return Types.BINARY;
        if (value instanceof UUID) return Types.OTHER;
        if (value instanceof java.sql.Date) return Types.DATE;
        if (value instanceof java.sql.Time) return Types.TIME;
        if (value instanceof java.sql.Timestamp) return Types.TIMESTAMP;
        return Types.VARCHAR;
    }
    @Override public String getColumnTypeName(int column) {
        Object value = sample(column);
        return value == null ? "TEXT" : value.getClass().getSimpleName().toUpperCase();
    }
    @Override public boolean isReadOnly(int column) { return true; }
    @Override public boolean isWritable(int column) { return false; }
    @Override public boolean isDefinitelyWritable(int column) { return false; }
    @Override public String getColumnClassName(int column) {
        Object value = sample(column);
        return value == null ? "java.lang.String" : value.getClass().getName();
    }
    @Override public <T> T unwrap(Class<T> iface) throws SQLException {
        if (iface.isInstance(this)) return iface.cast(this);
        throw new SQLException("not a wrapper for " + iface.getName());
    }
    @Override public boolean isWrapperFor(Class<?> iface) { return iface.isInstance(this); }
}
