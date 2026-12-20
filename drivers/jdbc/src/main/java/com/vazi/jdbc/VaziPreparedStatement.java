package com.vazi.jdbc;

// UNTESTED-NO-TOOLCHAIN: see EvpClient.java header. Source-complete,
// never compiled or run on the build machine (no Java toolchain).


import java.sql.*;
import java.util.ArrayList;
import java.util.List;

/** JDBC PreparedStatement backed by VZP PREPARE/EXECUTE. */
public final class VaziPreparedStatement extends VaziStatement implements PreparedStatement {
    private final String sql;
    private final long preparedId;
    private final List<Object> params = new ArrayList<>();
    private final List<List<Object>> batchParams = new ArrayList<>();

    VaziPreparedStatement(VaziConnection connection, String sql) throws SQLException {
        super(connection);
        this.sql = sql;
        this.preparedId = connection.client.prepare(sql);
    }

    private void setParam(int index, Object value) throws SQLException {
        if (index < 1) throw new SQLException("parameter index must be >= 1", "HY000", 1001);
        while (params.size() < index) params.add(null);
        params.set(index - 1, value);
    }

    @Override public void setObject(int parameterIndex, Object x) throws SQLException {
        setParam(parameterIndex, x);
    }
    @Override public void clearParameters() { params.clear(); }

    @Override public ResultSet executeQuery() throws SQLException {
        checkOpen();
        EvpClient.Result result = connection.client.executePrepared(preparedId, params);
        return new VaziResultSet(this, result);
    }
    @Override public int executeUpdate() throws SQLException {
        checkOpen();
        EvpClient.Result result = connection.client.executePrepared(preparedId, params);
        return (int) result.rowsAffected;
    }
    @Override public boolean execute() throws SQLException {
        checkOpen();
        EvpClient.Result result = connection.client.executePrepared(preparedId, params);
        return !result.columns.isEmpty();
    }
    @Override public void addBatch() { batchParams.add(new ArrayList<>(params)); }
    @Override public int[] executeBatch() throws SQLException {
        int[] counts = new int[batchParams.size()];
        for (int i = 0; i < batchParams.size(); i++) {
            EvpClient.Result result =
                    connection.client.executePrepared(preparedId, batchParams.get(i));
            counts[i] = (int) result.rowsAffected;
        }
        batchParams.clear();
        return counts;
    }
    @Override public void close() {
        try { connection.client.closePrepared(preparedId); } catch (SQLException ignored) { }
        super.close();
    }
    @Override public ResultSetMetaData getMetaData() throws SQLException {
        throw new SQLFeatureNotSupportedException(
                "prepared-statement metadata not available before execution");
    }
    @Override public ParameterMetaData getParameterMetaData() throws SQLException {
        throw new SQLFeatureNotSupportedException("parameter metadata not supported");
    }
    String sql() { return sql; }

    @Override public void setNull(int parameterIndex, int sqlType) throws SQLException { setObject(parameterIndex, null); }
    @Override public void setBoolean(int parameterIndex, boolean x) throws SQLException { setObject(parameterIndex, x); }
    @Override public void setByte(int parameterIndex, byte x) throws SQLException { setObject(parameterIndex, (short) x); }
    @Override public void setShort(int parameterIndex, short x) throws SQLException { setObject(parameterIndex, x); }
    @Override public void setInt(int parameterIndex, int x) throws SQLException { setObject(parameterIndex, x); }
    @Override public void setLong(int parameterIndex, long x) throws SQLException { setObject(parameterIndex, x); }
    @Override public void setFloat(int parameterIndex, float x) throws SQLException { setObject(parameterIndex, x); }
    @Override public void setDouble(int parameterIndex, double x) throws SQLException { setObject(parameterIndex, x); }
    @Override public void setBigDecimal(int parameterIndex, java.math.BigDecimal x) throws SQLException { setObject(parameterIndex, x); }
    @Override public void setString(int parameterIndex, String x) throws SQLException { setObject(parameterIndex, x); }
    @Override public void setBytes(int parameterIndex, byte[] x) throws SQLException { setObject(parameterIndex, x); }
    @Override public void setDate(int parameterIndex, java.sql.Date x) throws SQLException { setObject(parameterIndex, x); }
    @Override public void setTime(int parameterIndex, java.sql.Time x) throws SQLException { setObject(parameterIndex, x); }
    @Override public void setTimestamp(int parameterIndex, java.sql.Timestamp x) throws SQLException { setObject(parameterIndex, x); }
    @Override public void setObject(int parameterIndex, Object x, int targetSqlType) throws SQLException { setObject(parameterIndex, x); }
    @Override public void setObject(int parameterIndex, Object x, int targetSqlType, int scaleOrLength) throws SQLException { setObject(parameterIndex, x); }
    @Override public void setNull(int parameterIndex, int sqlType, String typeName) throws SQLException { setObject(parameterIndex, null); }
    @Override public void setDate(int parameterIndex, java.sql.Date x, java.util.Calendar cal) throws SQLException { setObject(parameterIndex, x); }
    @Override public void setTime(int parameterIndex, java.sql.Time x, java.util.Calendar cal) throws SQLException { setObject(parameterIndex, x); }
    @Override public void setTimestamp(int parameterIndex, java.sql.Timestamp x, java.util.Calendar cal) throws SQLException { setObject(parameterIndex, x); }
    @Override public void setURL(int parameterIndex, java.net.URL x) throws SQLException { setObject(parameterIndex, x == null ? null : x.toString()); }
    @Override public void setNString(int parameterIndex, String value) throws SQLException { setObject(parameterIndex, value); }
    @Override public void setAsciiStream(int parameterIndex, java.io.InputStream x, int length) throws SQLException { throw new SQLFeatureNotSupportedException("stream/LOB parameters not supported"); }
    @Override public void setUnicodeStream(int parameterIndex, java.io.InputStream x, int length) throws SQLException { throw new SQLFeatureNotSupportedException("stream/LOB parameters not supported"); }
    @Override public void setBinaryStream(int parameterIndex, java.io.InputStream x, int length) throws SQLException { throw new SQLFeatureNotSupportedException("stream/LOB parameters not supported"); }
    @Override public void setCharacterStream(int parameterIndex, java.io.Reader reader, int length) throws SQLException { throw new SQLFeatureNotSupportedException("stream/LOB parameters not supported"); }
    @Override public void setRef(int parameterIndex, Ref x) throws SQLException { throw new SQLFeatureNotSupportedException("stream/LOB parameters not supported"); }
    @Override public void setBlob(int parameterIndex, Blob x) throws SQLException { throw new SQLFeatureNotSupportedException("stream/LOB parameters not supported"); }
    @Override public void setClob(int parameterIndex, Clob x) throws SQLException { throw new SQLFeatureNotSupportedException("stream/LOB parameters not supported"); }
    @Override public void setArray(int parameterIndex, Array x) throws SQLException { throw new SQLFeatureNotSupportedException("stream/LOB parameters not supported"); }
    @Override public void setRowId(int parameterIndex, RowId x) throws SQLException { throw new SQLFeatureNotSupportedException("stream/LOB parameters not supported"); }
    @Override public void setNCharacterStream(int parameterIndex, java.io.Reader value, long length) throws SQLException { throw new SQLFeatureNotSupportedException("stream/LOB parameters not supported"); }
    @Override public void setNClob(int parameterIndex, NClob value) throws SQLException { throw new SQLFeatureNotSupportedException("stream/LOB parameters not supported"); }
    @Override public void setSQLXML(int parameterIndex, SQLXML xmlObject) throws SQLException { throw new SQLFeatureNotSupportedException("stream/LOB parameters not supported"); }
    @Override public void setAsciiStream(int parameterIndex, java.io.InputStream x, long length) throws SQLException { throw new SQLFeatureNotSupportedException("stream/LOB parameters not supported"); }
    @Override public void setBinaryStream(int parameterIndex, java.io.InputStream x, long length) throws SQLException { throw new SQLFeatureNotSupportedException("stream/LOB parameters not supported"); }
    @Override public void setCharacterStream(int parameterIndex, java.io.Reader reader, long length) throws SQLException { throw new SQLFeatureNotSupportedException("stream/LOB parameters not supported"); }
    @Override public void setAsciiStream(int parameterIndex, java.io.InputStream x) throws SQLException { throw new SQLFeatureNotSupportedException("stream/LOB parameters not supported"); }
    @Override public void setBinaryStream(int parameterIndex, java.io.InputStream x) throws SQLException { throw new SQLFeatureNotSupportedException("stream/LOB parameters not supported"); }
    @Override public void setCharacterStream(int parameterIndex, java.io.Reader reader) throws SQLException { throw new SQLFeatureNotSupportedException("stream/LOB parameters not supported"); }
    @Override public void setNCharacterStream(int parameterIndex, java.io.Reader value) throws SQLException { throw new SQLFeatureNotSupportedException("stream/LOB parameters not supported"); }
    @Override public void setClob(int parameterIndex, java.io.Reader reader, long length) throws SQLException { throw new SQLFeatureNotSupportedException("stream/LOB parameters not supported"); }
    @Override public void setBlob(int parameterIndex, java.io.InputStream inputStream, long length) throws SQLException { throw new SQLFeatureNotSupportedException("stream/LOB parameters not supported"); }
    @Override public void setNClob(int parameterIndex, java.io.Reader reader, long length) throws SQLException { throw new SQLFeatureNotSupportedException("stream/LOB parameters not supported"); }
    @Override public void setClob(int parameterIndex, java.io.Reader reader) throws SQLException { throw new SQLFeatureNotSupportedException("stream/LOB parameters not supported"); }
    @Override public void setBlob(int parameterIndex, java.io.InputStream inputStream) throws SQLException { throw new SQLFeatureNotSupportedException("stream/LOB parameters not supported"); }
    @Override public void setNClob(int parameterIndex, java.io.Reader reader) throws SQLException { throw new SQLFeatureNotSupportedException("stream/LOB parameters not supported"); }
}