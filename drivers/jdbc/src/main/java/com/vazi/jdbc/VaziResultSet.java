package com.vazi.jdbc;

// UNTESTED-NO-TOOLCHAIN: see EvpClient.java header. Source-complete,
// never compiled or run on the build machine (no Java toolchain).


import java.math.BigDecimal;
import java.sql.*;
import java.util.List;
import java.util.Map;

/** Forward-only, read-only, fully materialized ResultSet. */
public final class VaziResultSet implements ResultSet {
    private final Statement statement;
    private final EvpClient.Result result;
    private int cursor = -1;
    private boolean closed = false;
    private boolean wasNull = false;

    VaziResultSet(Statement statement, EvpClient.Result result) {
        this.statement = statement;
        this.result = result;
    }

    private Object value(int columnIndex) throws SQLException {
        if (closed) throw new SQLException("result set is closed", "HY000", 1012);
        if (cursor < 0 || cursor >= result.rows.size()) {
            throw new SQLException("no current row (call next() first)", "HY000", 1001);
        }
        if (columnIndex < 1 || columnIndex > result.columns.size()) {
            throw new SQLException("invalid column index " + columnIndex, "HY000", 1001);
        }
        Object value = result.rows.get(cursor).get(columnIndex - 1);
        wasNull = value == null;
        return value;
    }

    @Override public boolean next() {
        if (cursor + 1 < result.rows.size()) { cursor++; return true; }
        cursor = result.rows.size();
        return false;
    }
    @Override public void close() { closed = true; }
    @Override public boolean isClosed() { return closed; }
    @Override public boolean wasNull() { return wasNull; }
    @Override public int findColumn(String columnLabel) throws SQLException {
        for (int i = 0; i < result.columns.size(); i++) {
            if (result.columns.get(i).equalsIgnoreCase(columnLabel)) return i + 1;
        }
        throw new SQLException("no column " + columnLabel, "HY000", 6003);
    }
    @Override public Object getObject(int columnIndex) throws SQLException { return value(columnIndex); }
    @Override public Object getObject(String columnLabel) throws SQLException { return value(findColumn(columnLabel)); }
    // Both getObject(index/label, Class) overloads are abstract in
    // java.sql.ResultSet (no defaults), so they must be implemented here.
    @Override public <T> T getObject(int columnIndex, Class<T> type) throws SQLException {
        if (type == null) throw new SQLException("type must not be null", "HY000", 1001);
        Object v = value(columnIndex);
        if (v == null) return null;
        if (type.isInstance(v)) return type.cast(v);
        Object converted = null;
        if (type == String.class) {
            converted = v.toString();
        } else if (v instanceof Number) {
            Number n = (Number) v;
            if (type == Byte.class) converted = n.byteValue();
            else if (type == Short.class) converted = n.shortValue();
            else if (type == Integer.class) converted = n.intValue();
            else if (type == Long.class) converted = n.longValue();
            else if (type == Float.class) converted = n.floatValue();
            else if (type == Double.class) converted = n.doubleValue();
            else if (type == BigDecimal.class) converted = new BigDecimal(v.toString());
            else if (type == Boolean.class) converted = n.longValue() != 0;
        } else if (type == Boolean.class && v instanceof String) {
            converted = Boolean.parseBoolean((String) v);
        } else if (type == BigDecimal.class && v instanceof VaziMoney) {
            converted = new BigDecimal(((VaziMoney) v).minor, 2);
        } else if (type == java.time.LocalDate.class && v instanceof Date) {
            converted = ((Date) v).toLocalDate();
        } else if (type == java.time.LocalTime.class && v instanceof Time) {
            converted = ((Time) v).toLocalTime();
        } else if (type == java.time.LocalDateTime.class && v instanceof Timestamp) {
            converted = ((Timestamp) v).toLocalDateTime();
        } else if (type == java.util.UUID.class && v instanceof String) {
            converted = java.util.UUID.fromString((String) v);
        }
        if (converted == null) {
            throw new SQLFeatureNotSupportedException(
                    "cannot convert " + v.getClass().getName() + " to " + type.getName());
        }
        return type.cast(converted);
    }
    @Override public <T> T getObject(String columnLabel, Class<T> type) throws SQLException {
        return getObject(findColumn(columnLabel), type);
    }
    @Override public String getString(int columnIndex) throws SQLException {
        Object v = value(columnIndex);
        return v == null ? null : v.toString();
    }
    @Override public String getString(String columnLabel) throws SQLException { return getString(findColumn(columnLabel)); }
    @Override public boolean getBoolean(int columnIndex) throws SQLException {
        Object v = value(columnIndex);
        return v instanceof Boolean ? (Boolean) v : v != null && Boolean.parseBoolean(v.toString());
    }
    @Override public boolean getBoolean(String columnLabel) throws SQLException { return getBoolean(findColumn(columnLabel)); }
    @Override public byte getByte(int columnIndex) throws SQLException { return (byte) getLong(columnIndex); }
    @Override public byte getByte(String columnLabel) throws SQLException { return getByte(findColumn(columnLabel)); }
    @Override public short getShort(int columnIndex) throws SQLException { return (short) getLong(columnIndex); }
    @Override public short getShort(String columnLabel) throws SQLException { return getShort(findColumn(columnLabel)); }
    @Override public int getInt(int columnIndex) throws SQLException { return (int) getLong(columnIndex); }
    @Override public int getInt(String columnLabel) throws SQLException { return getInt(findColumn(columnLabel)); }
    @Override public long getLong(int columnIndex) throws SQLException {
        Object v = value(columnIndex);
        return v == null ? 0 : ((Number) v).longValue();
    }
    @Override public long getLong(String columnLabel) throws SQLException { return getLong(findColumn(columnLabel)); }
    @Override public float getFloat(int columnIndex) throws SQLException { return (float) getDouble(columnIndex); }
    @Override public float getFloat(String columnLabel) throws SQLException { return getFloat(findColumn(columnLabel)); }
    @Override public double getDouble(int columnIndex) throws SQLException {
        Object v = value(columnIndex);
        return v == null ? 0 : ((Number) v).doubleValue();
    }
    @Override public double getDouble(String columnLabel) throws SQLException { return getDouble(findColumn(columnLabel)); }
    @Override public BigDecimal getBigDecimal(int columnIndex) throws SQLException {
        Object v = value(columnIndex);
        if (v == null) return null;
        if (v instanceof BigDecimal) return (BigDecimal) v;
        if (v instanceof VaziMoney) return new BigDecimal(((VaziMoney) v).minor, 2);
        return new BigDecimal(v.toString());
    }
    @Override public BigDecimal getBigDecimal(String columnLabel) throws SQLException { return getBigDecimal(findColumn(columnLabel)); }
    @SuppressWarnings("deprecation")
    @Override public BigDecimal getBigDecimal(int columnIndex, int scale) throws SQLException {
        BigDecimal v = getBigDecimal(columnIndex);
        return v == null ? null : v.setScale(scale, java.math.RoundingMode.HALF_UP);
    }
    @SuppressWarnings("deprecation")
    @Override public BigDecimal getBigDecimal(String columnLabel, int scale) throws SQLException {
        return getBigDecimal(findColumn(columnLabel), scale);
    }
    @Override public byte[] getBytes(int columnIndex) throws SQLException {
        Object v = value(columnIndex);
        return v == null ? null : (byte[]) v;
    }
    @Override public byte[] getBytes(String columnLabel) throws SQLException { return getBytes(findColumn(columnLabel)); }
    @Override public Date getDate(int columnIndex) throws SQLException {
        Object v = value(columnIndex);
        return v == null ? null : (Date) v;
    }
    @Override public Date getDate(String columnLabel) throws SQLException { return getDate(findColumn(columnLabel)); }
    @Override public Date getDate(int columnIndex, java.util.Calendar cal) throws SQLException { return getDate(columnIndex); }
    @Override public Date getDate(String columnLabel, java.util.Calendar cal) throws SQLException { return getDate(columnLabel); }
    @Override public Time getTime(int columnIndex) throws SQLException {
        Object v = value(columnIndex);
        return v == null ? null : (Time) v;
    }
    @Override public Time getTime(String columnLabel) throws SQLException { return getTime(findColumn(columnLabel)); }
    @Override public Time getTime(int columnIndex, java.util.Calendar cal) throws SQLException { return getTime(columnIndex); }
    @Override public Time getTime(String columnLabel, java.util.Calendar cal) throws SQLException { return getTime(columnLabel); }
    @Override public Timestamp getTimestamp(int columnIndex) throws SQLException {
        Object v = value(columnIndex);
        return v == null ? null : (Timestamp) v;
    }
    @Override public Timestamp getTimestamp(String columnLabel) throws SQLException { return getTimestamp(findColumn(columnLabel)); }
    @Override public Timestamp getTimestamp(int columnIndex, java.util.Calendar cal) throws SQLException { return getTimestamp(columnIndex); }
    @Override public Timestamp getTimestamp(String columnLabel, java.util.Calendar cal) throws SQLException { return getTimestamp(columnLabel); }
    @Override public SQLWarning getWarnings() { return null; }
    @Override public void clearWarnings() { }
    @Override public String getCursorName() throws SQLException {
        throw new SQLFeatureNotSupportedException("named cursors not supported");
    }
    @Override public ResultSetMetaData getMetaData() {
        return new VaziResultSetMetaData(result);
    }
    @Override public Statement getStatement() { return statement; }
    @Override public boolean isBeforeFirst() { return cursor < 0 && !result.rows.isEmpty(); }
    @Override public boolean isAfterLast() { return cursor >= result.rows.size() && !result.rows.isEmpty(); }
    @Override public boolean isFirst() { return cursor == 0; }
    @Override public boolean isLast() { return cursor == result.rows.size() - 1; }
    @Override public void beforeFirst() { cursor = -1; }
    @Override public void afterLast() { cursor = result.rows.size(); }
    @Override public boolean first() {
        if (result.rows.isEmpty()) return false;
        cursor = 0;
        return true;
    }
    @Override public boolean last() {
        if (result.rows.isEmpty()) return false;
        cursor = result.rows.size() - 1;
        return true;
    }
    @Override public int getRow() { return cursor >= 0 && cursor < result.rows.size() ? cursor + 1 : 0; }
    @Override public boolean absolute(int row) {
        int target = row > 0 ? row - 1 : result.rows.size() + row;
        if (target < 0 || target >= result.rows.size()) return false;
        cursor = target;
        return true;
    }
    @Override public boolean relative(int rows) { return absolute(getRow() + rows); }
    @Override public boolean previous() {
        if (cursor > 0) { cursor--; return true; }
        cursor = -1;
        return false;
    }
    @Override public void setFetchDirection(int direction) { }
    @Override public int getFetchDirection() { return ResultSet.FETCH_FORWARD; }
    @Override public void setFetchSize(int rows) { }
    @Override public int getFetchSize() { return 0; }
    @Override public int getType() { return ResultSet.TYPE_FORWARD_ONLY; }
    @Override public int getConcurrency() { return ResultSet.CONCUR_READ_ONLY; }
    @Override public boolean rowUpdated() { return false; }
    @Override public boolean rowInserted() { return false; }
    @Override public boolean rowDeleted() { return false; }
    @Override public int getHoldability() { return ResultSet.HOLD_CURSORS_OVER_COMMIT; }
    @Override public String getNString(int columnIndex) throws SQLException { return getString(columnIndex); }
    @Override public String getNString(String columnLabel) throws SQLException { return getString(columnLabel); }
    @Override public <T> T unwrap(Class<T> iface) throws SQLException {
        if (iface.isInstance(this)) return iface.cast(this);
        throw new SQLException("not a wrapper for " + iface.getName());
    }
    @Override public boolean isWrapperFor(Class<?> iface) { return iface.isInstance(this); }

    @Override public java.io.InputStream getAsciiStream(int columnIndex) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public java.io.InputStream getAsciiStream(String columnLabel) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public java.io.InputStream getUnicodeStream(int columnIndex) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public java.io.InputStream getUnicodeStream(String columnLabel) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public java.io.InputStream getBinaryStream(int columnIndex) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public java.io.InputStream getBinaryStream(String columnLabel) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public java.io.Reader getCharacterStream(int columnIndex) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public java.io.Reader getCharacterStream(String columnLabel) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public java.io.Reader getNCharacterStream(int columnIndex) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public java.io.Reader getNCharacterStream(String columnLabel) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public Ref getRef(int columnIndex) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public Ref getRef(String columnLabel) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public Blob getBlob(int columnIndex) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public Blob getBlob(String columnLabel) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public Clob getClob(int columnIndex) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public Clob getClob(String columnLabel) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public Array getArray(int columnIndex) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public Array getArray(String columnLabel) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public java.net.URL getURL(int columnIndex) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public java.net.URL getURL(String columnLabel) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public RowId getRowId(int columnIndex) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public RowId getRowId(String columnLabel) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public NClob getNClob(int columnIndex) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public NClob getNClob(String columnLabel) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public SQLXML getSQLXML(int columnIndex) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public SQLXML getSQLXML(String columnLabel) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public Object getObject(int columnIndex, Map<String, Class<?>> map) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public Object getObject(String columnLabel, Map<String, Class<?>> map) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateNull(int columnIndex) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateNull(String columnLabel) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateBoolean(int columnIndex, boolean x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateBoolean(String columnLabel, boolean x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateByte(int columnIndex, byte x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateByte(String columnLabel, byte x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateShort(int columnIndex, short x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateShort(String columnLabel, short x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateInt(int columnIndex, int x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateInt(String columnLabel, int x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateLong(int columnIndex, long x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateLong(String columnLabel, long x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateFloat(int columnIndex, float x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateFloat(String columnLabel, float x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateDouble(int columnIndex, double x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateDouble(String columnLabel, double x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateBigDecimal(int columnIndex, BigDecimal x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateBigDecimal(String columnLabel, BigDecimal x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateString(int columnIndex, String x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateString(String columnLabel, String x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateBytes(int columnIndex, byte[] x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateBytes(String columnLabel, byte[] x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateDate(int columnIndex, Date x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateDate(String columnLabel, Date x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateTime(int columnIndex, Time x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateTime(String columnLabel, Time x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateTimestamp(int columnIndex, Timestamp x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateTimestamp(String columnLabel, Timestamp x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateAsciiStream(int columnIndex, java.io.InputStream x, int length) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateAsciiStream(String columnLabel, java.io.InputStream x, int length) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateBinaryStream(int columnIndex, java.io.InputStream x, int length) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateBinaryStream(String columnLabel, java.io.InputStream x, int length) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateCharacterStream(int columnIndex, java.io.Reader x, int length) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateCharacterStream(String columnLabel, java.io.Reader x, int length) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateObject(int columnIndex, Object x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateObject(String columnLabel, Object x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateRef(int columnIndex, Ref x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateRef(String columnLabel, Ref x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateBlob(int columnIndex, Blob x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateBlob(String columnLabel, Blob x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateClob(int columnIndex, Clob x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateClob(String columnLabel, Clob x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateArray(int columnIndex, Array x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateArray(String columnLabel, Array x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateRowId(int columnIndex, RowId x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateRowId(String columnLabel, RowId x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateNString(int columnIndex, String x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateNString(String columnLabel, String x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateNCharacterStream(int columnIndex, java.io.Reader x, long length) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateNCharacterStream(String columnLabel, java.io.Reader x, long length) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateNClob(int columnIndex, NClob x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateNClob(String columnLabel, NClob x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateSQLXML(int columnIndex, SQLXML x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateSQLXML(String columnLabel, SQLXML x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateObject(int columnIndex, Object x, int scaleOrLength) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateObject(String columnLabel, Object x, int scaleOrLength) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    // The long-length and no-length update*Stream/Blob/Clob/NClob
    // overloads are abstract in java.sql.ResultSet too (no defaults).
    @Override public void updateAsciiStream(int columnIndex, java.io.InputStream x, long length) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateAsciiStream(String columnLabel, java.io.InputStream x, long length) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateBinaryStream(int columnIndex, java.io.InputStream x, long length) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateBinaryStream(String columnLabel, java.io.InputStream x, long length) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateCharacterStream(int columnIndex, java.io.Reader x, long length) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateCharacterStream(String columnLabel, java.io.Reader x, long length) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateBlob(int columnIndex, java.io.InputStream x, long length) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateBlob(String columnLabel, java.io.InputStream x, long length) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateClob(int columnIndex, java.io.Reader x, long length) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateClob(String columnLabel, java.io.Reader x, long length) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateNClob(int columnIndex, java.io.Reader x, long length) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateNClob(String columnLabel, java.io.Reader x, long length) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateNCharacterStream(int columnIndex, java.io.Reader x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateNCharacterStream(String columnLabel, java.io.Reader x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateAsciiStream(int columnIndex, java.io.InputStream x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateAsciiStream(String columnLabel, java.io.InputStream x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateBinaryStream(int columnIndex, java.io.InputStream x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateBinaryStream(String columnLabel, java.io.InputStream x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateCharacterStream(int columnIndex, java.io.Reader x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateCharacterStream(String columnLabel, java.io.Reader x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateBlob(int columnIndex, java.io.InputStream x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateBlob(String columnLabel, java.io.InputStream x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateClob(int columnIndex, java.io.Reader x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateClob(String columnLabel, java.io.Reader x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateNClob(int columnIndex, java.io.Reader x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateNClob(String columnLabel, java.io.Reader x) throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void insertRow() throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void updateRow() throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void deleteRow() throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void refreshRow() throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void cancelRowUpdates() throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void moveToInsertRow() throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
    @Override public void moveToCurrentRow() throws SQLException { throw new SQLFeatureNotSupportedException("not supported by VAZI JDBC driver"); }
}