package com.vazi.jdbc;

// UNTESTED-NO-TOOLCHAIN: no Java compiler was available on the build
// machine when this driver was written (Phase 9, 2026-12-19). The
// VZP/1 framing and value codec mirror docs/VZP_PROTOCOL.md and the
// tested Rust/TypeScript/Python SDKs byte for byte, but this code has
// never been compiled or run. Treat as source-complete, unverified.

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.zip.CRC32;

/** Minimal VZP/1 client: HELLO/AUTH/QUERY/PREPARE/EXECUTE/BEGIN/
 * COMMIT/ROLLBACK/PING/BYE over one socket, one in-flight request. */
final class EvpClient implements AutoCloseable {
    static final int MSG_HELLO = 1;
    static final int MSG_AUTH = 2;
    static final int MSG_QUERY = 3;
    static final int MSG_PREPARE = 4;
    static final int MSG_EXECUTE = 5;
    static final int MSG_BEGIN = 6;
    static final int MSG_COMMIT = 7;
    static final int MSG_ROLLBACK = 8;
    static final int MSG_PING = 9;
    static final int MSG_BYE = 10;
    static final int MSG_CLOSE_PREPARED = 11;

    static final int MSG_HELLO_OK = 101;
    static final int MSG_AUTH_OK = 102;
    static final int MSG_RESULT_BEGIN = 103;
    static final int MSG_ROW_BATCH = 104;
    static final int MSG_RESULT_END = 105;
    static final int MSG_PREPARED = 106;
    static final int MSG_OK = 107;
    static final int MSG_PONG = 108;
    static final int MSG_ERROR = 109;
    static final int MSG_BYE_OK = 110;

    private static final int MAX_FRAME = 160 * 1024 * 1024; // protocol default; media values

    private final Socket socket;
    private final DataInputStream in;
    private final DataOutputStream out;

    String database;
    String role;
    Long pinnedRevision;
    Long leaseId;
    boolean authRequired;

    static final class Result {
        List<String> columns = new ArrayList<>();
        List<List<Object>> rows = new ArrayList<>();
        long rowsAffected;
        String message = "";
    }

    private static final class Frame {
        final int type;
        final byte[] payload;
        Frame(int type, byte[] payload) { this.type = type; this.payload = payload; }
    }

    EvpClient(String host, int port, String database, Long revision,
              String username, String password) throws SQLException {
        try {
            socket = new Socket(host, port);
            socket.setTcpNoDelay(true);
            in = new DataInputStream(socket.getInputStream());
            out = new DataOutputStream(socket.getOutputStream());

            Writer hello = new Writer();
            hello.u16(1).u16(1).string(database == null ? "" : database)
                 .optU64(revision).string("vazi-jdbc").string("3.0.0").bool(false);
            writeFrame(MSG_HELLO, hello.toBytes());
            Frame helloOk = expect(MSG_HELLO_OK);
            Reader r = new Reader(helloOk.payload);
            r.u16(); // negotiated version
            r.string(); // server name
            r.string(); // server version
            this.database = r.string();
            r.optU64(); // active revision
            authRequired = r.bool();
            r.u32(); // max frame
            pinnedRevision = r.optU64();
            leaseId = r.optU64();
            int roleCode = r.u8();
            role = roleName(roleCode);

            if (authRequired) {
                if (username == null) {
                    throw new SQLException("VAZI server requires authentication; "
                            + "pass user/password properties", "28000", 1010);
                }
                Writer auth = new Writer();
                auth.string(username).string(password == null ? "" : password);
                writeFrame(MSG_AUTH, auth.toBytes());
                Frame authOk = expect(MSG_AUTH_OK);
                Reader ar = new Reader(authOk.payload);
                ar.string(); // username
                role = roleName(ar.u8());
                pinnedRevision = ar.optU64();
                leaseId = ar.optU64();
            }
        } catch (IOException e) {
            throw new SQLException("cannot connect to VAZI server: " + e.getMessage(),
                    "08001", 9001, e);
        }
    }

    private static String roleName(int code) {
        switch (code) {
            case 1: return "admin";
            case 2: return "readwrite";
            case 3: return "readonly";
            default: return null;
        }
    }

    synchronized Result query(String sql, List<Object> params) throws SQLException {
        Writer w = new Writer();
        w.string(sql).values(params);
        writeFrame(MSG_QUERY, w.toBytes());
        return readResult();
    }

    synchronized long prepare(String sql) throws SQLException {
        Writer w = new Writer();
        w.string(sql);
        writeFrame(MSG_PREPARE, w.toBytes());
        Frame frame = expect(MSG_PREPARED);
        Reader r = new Reader(frame.payload);
        return r.u64();
    }

    synchronized Result executePrepared(long id, List<Object> params) throws SQLException {
        Writer w = new Writer();
        w.u64(id).values(params);
        writeFrame(MSG_EXECUTE, w.toBytes());
        return readResult();
    }

    synchronized void closePrepared(long id) throws SQLException {
        Writer w = new Writer();
        w.u64(id);
        writeFrame(MSG_CLOSE_PREPARED, w.toBytes());
        expect(MSG_OK);
    }

    synchronized void begin(int isolationCode) throws SQLException {
        Writer w = new Writer();
        w.u8(isolationCode);
        writeFrame(MSG_BEGIN, w.toBytes());
        expect(MSG_OK);
    }

    synchronized void commit() throws SQLException {
        writeFrame(MSG_COMMIT, new byte[0]);
        expect(MSG_OK);
    }

    synchronized void rollback() throws SQLException {
        writeFrame(MSG_ROLLBACK, new byte[0]);
        expect(MSG_OK);
    }

    synchronized void ping() throws SQLException {
        Writer w = new Writer();
        w.u64(42);
        writeFrame(MSG_PING, w.toBytes());
        expect(MSG_PONG);
    }

    @Override
    public synchronized void close() {
        try {
            writeFrame(MSG_BYE, new byte[0]);
            readFrame();
        } catch (Exception ignored) {
            // Closing anyway.
        }
        try { socket.close(); } catch (IOException ignored) { }
    }

    boolean isClosed() {
        return socket.isClosed();
    }

    private Result readResult() throws SQLException {
        Result result = new Result();
        Frame begin = expect(MSG_RESULT_BEGIN);
        Reader br = new Reader(begin.payload);
        long columnCount = br.u32();
        for (long i = 0; i < columnCount; i++) {
            result.columns.add(br.string());
        }
        while (true) {
            Frame frame = readFrameChecked();
            if (frame.type == MSG_ROW_BATCH) {
                Reader rr = new Reader(frame.payload);
                long rowCount = rr.u32();
                for (long i = 0; i < rowCount; i++) {
                    result.rows.add(rr.values());
                }
            } else if (frame.type == MSG_RESULT_END) {
                Reader er = new Reader(frame.payload);
                result.rowsAffected = er.u64();
                result.message = er.string();
                er.u64(); // total rows
                pinnedRevision = er.optU64();
                return result;
            } else {
                throw protocolError("unexpected frame type " + frame.type + " in result");
            }
        }
    }

    private Frame expect(int type) throws SQLException {
        Frame frame = readFrameChecked();
        if (frame.type != type) {
            throw protocolError("expected frame " + type + ", got " + frame.type);
        }
        return frame;
    }

    private Frame readFrameChecked() throws SQLException {
        Frame frame = readFrame();
        if (frame.type == MSG_ERROR) {
            Reader r = new Reader(frame.payload);
            long code = r.u32();
            String message = r.string();
            throw new SQLException("[VAZI-" + code + "] " + message,
                    sqlState(code), (int) code);
        }
        return frame;
    }

    private static String sqlState(long code) {
        if (code == 1010) return "28P01";
        if (code == 1011) return "42501";
        if (code == 4001) return "23505";
        if (code == 6001) return "42601";
        if (code == 6002) return "42P01";
        if (code == 6003) return "42703";
        return "HY000";
    }

    private static SQLException protocolError(String message) {
        return new SQLException(message, "08P01", 1012);
    }

    private void writeFrame(int type, byte[] payload) throws SQLException {
        try {
            ByteArrayOutputStream frame = new ByteArrayOutputStream();
            frame.write(new byte[] { 'E', 'V', 'P', '1', 1, (byte) type, 0, 0 });
            frame.write(ByteBuffer.allocate(4).putInt(payload.length).array());
            frame.write(payload);
            CRC32 crc = new CRC32();
            crc.update(frame.toByteArray());
            frame.write(ByteBuffer.allocate(4).putInt((int) crc.getValue()).array());
            out.write(frame.toByteArray());
            out.flush();
        } catch (IOException e) {
            throw new SQLException("VZP write failed: " + e.getMessage(), "08006", 9001, e);
        }
    }

    private Frame readFrame() throws SQLException {
        try {
            byte[] header = new byte[12];
            in.readFully(header);
            if (header[0] != 'E' || header[1] != 'V' || header[2] != 'P' || header[3] != '1') {
                throw protocolError("bad VZP frame magic");
            }
            if (header[4] != 1) {
                throw protocolError("unsupported VZP version " + header[4]);
            }
            int type = header[5] & 0xFF;
            int length = ByteBuffer.wrap(header, 8, 4).getInt();
            if (length < 0 || length > MAX_FRAME) {
                throw protocolError("VZP frame too large: " + length);
            }
            byte[] payload = new byte[length];
            in.readFully(payload);
            byte[] crcBytes = new byte[4];
            in.readFully(crcBytes);
            CRC32 crc = new CRC32();
            crc.update(header);
            crc.update(payload);
            if ((int) crc.getValue() != ByteBuffer.wrap(crcBytes).getInt()) {
                throw protocolError("VZP frame CRC32 mismatch");
            }
            return new Frame(type, payload);
        } catch (EOFException e) {
            throw new SQLException("VAZI server closed the connection", "08006", 1012, e);
        } catch (IOException e) {
            throw new SQLException("VZP read failed: " + e.getMessage(), "08006", 9001, e);
        }
    }

    // --- Payload writer/reader (big-endian primitives) ---------------------

    static final class Writer {
        private final ByteArrayOutputStream buf = new ByteArrayOutputStream();

        Writer u8(int v) { buf.write(v & 0xFF); return this; }
        Writer bool(boolean v) { return u8(v ? 1 : 0); }
        Writer u16(int v) { write(ByteBuffer.allocate(2).putShort((short) v).array()); return this; }
        Writer u32(long v) { write(ByteBuffer.allocate(4).putInt((int) v).array()); return this; }
        Writer u64(long v) { write(ByteBuffer.allocate(8).putLong(v).array()); return this; }
        Writer bytes(byte[] b) { u32(b.length); write(b); return this; }
        Writer string(String s) { return bytes(s.getBytes(StandardCharsets.UTF_8)); }
        Writer optU64(Long v) {
            if (v == null) return bool(false);
            bool(true);
            return u64(v);
        }
        Writer values(List<Object> values) throws SQLException {
            u32(values.size());
            for (Object value : values) {
                bytes(encodeValue(value));
            }
            return this;
        }
        byte[] toBytes() { return buf.toByteArray(); }
        private void write(byte[] b) {
            try { buf.write(b); } catch (IOException e) { throw new IllegalStateException(e); }
        }
    }

    static final class Reader {
        private final ByteBuffer buf;

        Reader(byte[] payload) { this.buf = ByteBuffer.wrap(payload); }

        int u8() { return buf.get() & 0xFF; }
        boolean bool() { return u8() != 0; }
        int u16() { return buf.getShort() & 0xFFFF; }
        long u32() { return buf.getInt() & 0xFFFFFFFFL; }
        long u64() { return buf.getLong(); }
        byte[] bytes() {
            int length = (int) u32();
            byte[] out = new byte[length];
            buf.get(out);
            return out;
        }
        String string() { return new String(bytes(), StandardCharsets.UTF_8); }
        Long optU64() { return bool() ? u64() : null; }
        List<Object> values() throws SQLException {
            long count = u32();
            List<Object> out = new ArrayList<>();
            for (long i = 0; i < count; i++) {
                out.add(decodeValue(bytes()));
            }
            return out;
        }
    }

    // --- Typed values (Phase-0 encoding: version + tag + LE body) ----------

    static byte[] encodeValue(Object value) throws SQLException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.write(1); // encoding version
        if (value == null) {
            out.write(0);
        } else if (value instanceof Boolean) {
            out.write(1);
            out.write((Boolean) value ? 1 : 0);
        } else if (value instanceof Short) {
            out.write(2);
            writeLe(out, ByteBuffer.allocate(2).order(ByteOrder.LITTLE_ENDIAN)
                    .putShort((Short) value).array());
        } else if (value instanceof Integer) {
            out.write(3);
            writeLe(out, ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN)
                    .putInt((Integer) value).array());
        } else if (value instanceof Long) {
            out.write(4);
            writeLe(out, leLong((Long) value));
        } else if (value instanceof Double || value instanceof Float) {
            out.write(6);
            writeLe(out, ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN)
                    .putDouble(((Number) value).doubleValue()).array());
        } else if (value instanceof BigDecimal) {
            BigDecimal decimal = (BigDecimal) value;
            out.write(7);
            writeLe(out, i128Le(decimal.unscaledValue()));
            out.write(decimal.scale());
        } else if (value instanceof String) {
            out.write(8);
            writeLenBytes(out, ((String) value).getBytes(StandardCharsets.UTF_8));
        } else if (value instanceof byte[]) {
            out.write(9);
            writeLenBytes(out, (byte[]) value);
        } else if (value instanceof UUID) {
            UUID uuid = (UUID) value;
            out.write(10);
            writeLe(out, ByteBuffer.allocate(16)
                    .putLong(uuid.getMostSignificantBits())
                    .putLong(uuid.getLeastSignificantBits()).array());
        } else if (value instanceof java.sql.Date) {
            out.write(12);
            long days = ((java.sql.Date) value).toLocalDate().toEpochDay();
            writeLe(out, ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN)
                    .putInt((int) days).array());
        } else if (value instanceof java.sql.Time) {
            out.write(13);
            long micros = ((java.sql.Time) value).toLocalTime().toNanoOfDay() / 1000;
            writeLe(out, leLong(micros));
        } else if (value instanceof java.sql.Timestamp) {
            out.write(14);
            long micros = ((java.sql.Timestamp) value).toInstant().toEpochMilli() * 1000;
            writeLe(out, leLong(micros));
        } else if (value instanceof VaziMoney) {
            VaziMoney money = (VaziMoney) value;
            out.write(15);
            writeLe(out, i128Le(money.minor));
            writeLe(out, money.currency.getBytes(StandardCharsets.US_ASCII));
        } else {
            throw new SQLException("unsupported parameter type: "
                    + value.getClass().getName(), "HY000", 1001);
        }
        return out.toByteArray();
    }

    static Object decodeValue(byte[] encoded) throws SQLException {
        ByteBuffer buf = ByteBuffer.wrap(encoded).order(ByteOrder.LITTLE_ENDIAN);
        int version = buf.get() & 0xFF;
        if (version != 1) {
            throw new SQLException("unsupported value encoding version " + version,
                    "HY000", 1004);
        }
        int tag = buf.get() & 0xFF;
        switch (tag) {
            case 0: return null;
            case 1: return buf.get() != 0;
            case 2: return buf.getShort();
            case 3: return buf.getInt();
            case 4: return buf.getLong();
            case 5: return new BigInteger(Long.toUnsignedString(buf.getLong()));
            case 6: return buf.getDouble();
            case 7: {
                BigInteger scaled = i128FromLe(buf);
                int scale = buf.get() & 0xFF;
                return new BigDecimal(scaled, scale);
            }
            case 8: return readText(buf);
            case 9: {
                int length = buf.getInt();
                byte[] bytes = new byte[length];
                buf.get(bytes);
                return bytes;
            }
            case 10: {
                byte[] bytes = new byte[16];
                buf.get(bytes);
                ByteBuffer be = ByteBuffer.wrap(bytes);
                return new UUID(be.getLong(), be.getLong());
            }
            case 11: return readText(buf); // JSON as text
            case 12: return java.sql.Date.valueOf(
                    java.time.LocalDate.ofEpochDay(buf.getInt()));
            case 13: return java.sql.Time.valueOf(
                    java.time.LocalTime.ofNanoOfDay(buf.getLong() * 1000));
            case 14: return java.sql.Timestamp.from(
                    java.time.Instant.ofEpochMilli(buf.getLong() / 1000));
            case 15: {
                BigInteger minor = i128FromLe(buf);
                byte[] currency = new byte[3];
                buf.get(currency);
                return new VaziMoney(minor, new String(currency, StandardCharsets.US_ASCII));
            }
            case 16: return buf.getLong() / 100.0; // percentage
            case 17: // email
            case 18: // phone
                return readText(buf);
            case 19: {
                double lat = buf.getDouble();
                double lon = buf.getDouble();
                return "(" + lat + "," + lon + ")"; // geo as text
            }
            default:
                throw new SQLException("unknown value tag " + tag, "HY000", 1003);
        }
    }

    private static String readText(ByteBuffer buf) {
        int length = buf.getInt();
        byte[] bytes = new byte[length];
        buf.get(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    private static byte[] leLong(long value) {
        return ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(value).array();
    }

    private static byte[] i128Le(BigInteger value) {
        byte[] be = value.toByteArray();
        byte[] le = new byte[16];
        byte fill = value.signum() < 0 ? (byte) 0xFF : 0;
        java.util.Arrays.fill(le, fill);
        for (int i = 0; i < Math.min(be.length, 16); i++) {
            le[i] = be[be.length - 1 - i];
        }
        return le;
    }

    private static BigInteger i128FromLe(ByteBuffer buf) {
        byte[] le = new byte[16];
        buf.get(le);
        byte[] be = new byte[16];
        for (int i = 0; i < 16; i++) {
            be[i] = le[15 - i];
        }
        return new BigInteger(be);
    }

    private static void writeLe(ByteArrayOutputStream out, byte[] bytes) {
        try { out.write(bytes); } catch (IOException e) { throw new IllegalStateException(e); }
    }

    private static void writeLenBytes(ByteArrayOutputStream out, byte[] bytes) {
        writeLe(out, ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN)
                .putInt(bytes.length).array());
        writeLe(out, bytes);
    }
}
