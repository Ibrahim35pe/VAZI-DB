package io.vazi;

// UNTESTED-NO-TOOLCHAIN: see Values.java / README.md.

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.zip.CRC32;

/**
 * VZP/1 client: one connection = one pinned session (revision + lease
 * + transaction). Requests are serialised; safe to share between
 * threads. Plain TCP by default; TLS with certificate verification
 * via {@code tlsCaPath} (see ConnectOptions).
 */
public final class VaziClient implements AutoCloseable {
    private static final int PROTOCOL_VERSION = 1;
    private static final int DEFAULT_MAX_FRAME = 160 * 1024 * 1024;

    private static final int HELLO = 1, AUTH = 2, QUERY = 3, PREPARE = 4, EXECUTE = 5,
            BEGIN = 6, COMMIT = 7, ROLLBACK = 8, PING = 9, BYE = 10, CLOSE_PREPARED = 11;
    private static final int HELLO_OK = 101, AUTH_OK = 102, RESULT_BEGIN = 103,
            ROW_BATCH = 104, RESULT_END = 105, PREPARED = 106, OK = 107, PONG = 108,
            ERROR = 109, BYE_OK = 110;

    /** Error with the stable VAZI numeric code. */
    public static final class VaziError extends IOException {
        public final int code;

        public VaziError(int code, String message) {
            super("[VAZI-" + code + "] " + message);
            this.code = code;
        }
    }

    public static final class ConnectOptions {
        public String host = "127.0.0.1";
        public int port = 7654;
        public String database;          // null = server default
        public String username;
        public String password;
        public Long schemaRevision;      // pin; null = active head
        public String clientName = "vazi-java";
        public String clientVersion = "0.1.0";
        public boolean allowRetired = false;
        public int maxFrame = DEFAULT_MAX_FRAME;
        public int timeoutMillis = 10_000;
        /**
         * CA bundle PEM path; when set, enables TLS (VZP over TLS)
         * verified against that bundle. For the server's generated
         * self-signed dev certificate, pass its cert.pem (pinning).
         * Null = plain TCP (default). There is no insecure /
         * skip-verify option.
         */
        public String tlsCaPath;
        /** Name verified against the certificate (and sent as SNI);
         *  null = host. */
        public String tlsServerName;
    }

    public record QueryResult(List<String> columns, List<List<Object>> rows,
                              long rowsAffected, String message, Long pinnedRevision) {}

    public enum Isolation {
        DEFAULT(0), READ_COMMITTED(1), REPEATABLE_READ(2), SERIALIZABLE(3);
        final int code;

        Isolation(int code) {
            this.code = code;
        }
    }

    private final Socket socket;
    private final DataInputStream in;
    private final OutputStream out;
    private int maxFrame;
    private boolean closed = false;

    public String database;
    public String serverName;
    public String serverVersion;
    public int negotiatedVersion;
    public Long activeRevision;
    public String username;
    public String role;
    public Long pinnedRevision;
    public Long leaseId;
    public boolean inTransaction = false;

    private VaziClient(Socket socket, int maxFrame) throws IOException {
        this.socket = socket;
        this.in = new DataInputStream(socket.getInputStream());
        this.out = socket.getOutputStream();
        this.maxFrame = maxFrame;
    }

    // -- payload writer/reader (big-endian primitives) ------------------
    private static final class Writer {
        final ByteArrayOutputStream buf = new ByteArrayOutputStream();

        Writer u8(int v) { buf.write(v); return this; }
        Writer bool(boolean v) { return u8(v ? 1 : 0); }
        Writer u16(int v) { buf.writeBytes(ByteBuffer.allocate(2).putShort((short) v).array()); return this; }
        Writer u32(long v) { buf.writeBytes(ByteBuffer.allocate(4).putInt((int) v).array()); return this; }
        Writer u64(long v) { buf.writeBytes(ByteBuffer.allocate(8).putLong(v).array()); return this; }
        Writer bytes(byte[] b) { u32(b.length); buf.writeBytes(b); return this; }
        Writer str(String s) { return bytes(s.getBytes(StandardCharsets.UTF_8)); }
        Writer optU64(Long v) {
            if (v == null) {
                return bool(false);
            }
            bool(true);
            return u64(v);
        }
        Writer values(List<Object> vs) {
            u32(vs.size());
            for (Object v : vs) {
                bytes(Values.encode(v));
            }
            return this;
        }
        byte[] build() { return buf.toByteArray(); }
    }

    private static final class Reader {
        final byte[] buf;
        int pos;

        Reader(byte[] buf) { this.buf = buf; }

        byte[] take(int n) throws VaziError {
            if (pos + n > buf.length) {
                throw new VaziError(1012, "truncated message payload");
            }
            byte[] s = java.util.Arrays.copyOfRange(buf, pos, pos + n);
            pos += n;
            return s;
        }

        int u8() throws VaziError { return take(1)[0] & 0xff; }

        boolean bool() throws VaziError {
            int v = u8();
            if (v > 1) {
                throw new VaziError(1012, "invalid bool byte " + v);
            }
            return v == 1;
        }

        int u16() throws VaziError { return ByteBuffer.wrap(take(2)).getShort() & 0xffff; }
        long u32() throws VaziError { return ByteBuffer.wrap(take(4)).getInt() & 0xffffffffL; }
        long u64() throws VaziError { return ByteBuffer.wrap(take(8)).getLong(); }
        byte[] bytes() throws VaziError { return take((int) u32()); }
        String str() throws VaziError { return new String(bytes(), StandardCharsets.UTF_8); }

        Long optU64() throws VaziError {
            return bool() ? u64() : null;
        }

        List<Object> values() throws VaziError {
            long n = u32();
            List<Object> out = new ArrayList<>();
            for (long i = 0; i < n; i++) {
                try {
                    out.add(Values.decode(bytes()));
                } catch (IllegalArgumentException e) {
                    throw new VaziError(1012, e.getMessage());
                }
            }
            return out;
        }

        void finish() throws VaziError {
            if (pos != buf.length) {
                throw new VaziError(1012, "trailing bytes in message payload");
            }
        }
    }

    static byte[] encodeFrame(int msgType, byte[] payload) {
        ByteArrayOutputStream frame = new ByteArrayOutputStream();
        frame.writeBytes("EVP1".getBytes(StandardCharsets.US_ASCII));
        frame.write(PROTOCOL_VERSION);
        frame.write(msgType);
        frame.write(0);
        frame.write(0);
        frame.writeBytes(ByteBuffer.allocate(4).putInt(payload.length).array());
        frame.writeBytes(payload);
        byte[] body = frame.toByteArray();
        CRC32 crc = new CRC32();
        crc.update(body);
        frame.writeBytes(ByteBuffer.allocate(4).putInt((int) crc.getValue()).array());
        return frame.toByteArray();
    }

    /**
     * Wrap a connected socket in TLS, verifying the server
     * certificate against the CA bundle PEM at {@code tlsCaPath}
     * (or the pinned self-signed cert itself) and the server name
     * ({@code tlsServerName}, default host). Verification is
     * always on; the handshake completes before returning.
     */
    private static Socket wrapTls(Socket socket, ConnectOptions options)
            throws IOException {
        java.security.KeyStore trustStore;
        try {
            trustStore = java.security.KeyStore.getInstance(
                    java.security.KeyStore.getDefaultType());
            trustStore.load(null, null);
            java.security.cert.CertificateFactory factory =
                    java.security.cert.CertificateFactory.getInstance("X.509");
            int count = 0;
            try (java.io.InputStream in =
                         new java.io.FileInputStream(options.tlsCaPath)) {
                for (java.security.cert.Certificate cert :
                        factory.generateCertificates(in)) {
                    trustStore.setCertificateEntry("vazi-ca-" + count++, cert);
                }
            }
            if (count == 0) {
                throw new VaziError(1012, "no CERTIFICATE block in TLS CA bundle "
                        + options.tlsCaPath);
            }
        } catch (java.security.GeneralSecurityException e) {
            throw new VaziError(1012, "cannot read TLS CA bundle "
                    + options.tlsCaPath + ": " + e.getMessage());
        } catch (IOException e) {
            if (e instanceof VaziError vaziError) {
                throw vaziError;
            }
            throw new VaziError(1012, "cannot read TLS CA bundle "
                    + options.tlsCaPath + ": " + e.getMessage());
        }
        javax.net.ssl.SSLContext context;
        try {
            javax.net.ssl.TrustManagerFactory trustManagers =
                    javax.net.ssl.TrustManagerFactory.getInstance(
                            javax.net.ssl.TrustManagerFactory.getDefaultAlgorithm());
            trustManagers.init(trustStore);
            context = javax.net.ssl.SSLContext.getInstance("TLS");
            context.init(null, trustManagers.getTrustManagers(), null);
        } catch (java.security.GeneralSecurityException e) {
            throw new VaziError(1012, "TLS setup failed: " + e.getMessage());
        }
        String serverName = options.tlsServerName != null
                && !options.tlsServerName.isEmpty()
                ? options.tlsServerName : options.host;
        javax.net.ssl.SSLSocket tls = (javax.net.ssl.SSLSocket) context
                .getSocketFactory()
                .createSocket(socket, serverName, options.port, true);
        javax.net.ssl.SSLParameters parameters = tls.getSSLParameters();
        // Hostname verification against serverName (HTTPS rules).
        parameters.setEndpointIdentificationAlgorithm("HTTPS");
        parameters.setProtocols(new String[]{"TLSv1.3", "TLSv1.2"});
        tls.setSSLParameters(parameters);
        tls.setSoTimeout(options.timeoutMillis);
        tls.startHandshake();
        return tls;
    }

    public static VaziClient connect(ConnectOptions options) throws IOException {
        if (options.tlsCaPath == null && options.tlsServerName != null
                && !options.tlsServerName.isEmpty()) {
            // A server name alone must never silently mean plaintext.
            throw new VaziError(1012, "tlsServerName is set but tlsCaPath "
                    + "is not: TLS needs a CA bundle (plain TCP is the default)");
        }
        // Try every resolved address (e.g. localhost may resolve to
        // ::1 first while the server listens on 127.0.0.1 only),
        // like the Go/Dart SDKs' dialers.
        Socket socket = null;
        IOException lastError = null;
        for (java.net.InetAddress address :
                java.net.InetAddress.getAllByName(options.host)) {
            Socket candidate = new Socket();
            try {
                candidate.connect(
                        new java.net.InetSocketAddress(address, options.port),
                        options.timeoutMillis);
                socket = candidate;
                break;
            } catch (IOException e) {
                lastError = e;
                candidate.close();
            }
        }
        if (socket == null) {
            throw lastError != null ? lastError
                    : new VaziError(1012, "cannot resolve " + options.host);
        }
        socket.setSoTimeout(options.timeoutMillis);
        if (options.tlsCaPath != null) {
            try {
                socket = wrapTls(socket, options);
            } catch (IOException | RuntimeException e) {
                socket.close();
                throw e;
            }
        }
        VaziClient client = new VaziClient(socket, options.maxFrame);
        try {
            byte[] hello = new Writer().u16(1).u16(1)
                    .str(options.database == null ? "" : options.database)
                    .optU64(options.schemaRevision)
                    .str(options.clientName).str(options.clientVersion)
                    .bool(options.allowRetired).build();
            Reader r = new Reader(client.request(HELLO, hello, HELLO_OK));
            client.negotiatedVersion = r.u16();
            client.serverName = r.str();
            client.serverVersion = r.str();
            client.database = r.str();
            client.activeRevision = r.optU64();
            boolean authRequired = r.bool();
            client.maxFrame = Math.min(client.maxFrame, (int) r.u32());
            Long pinned = r.optU64();
            Long lease = r.optU64();
            int roleCode = r.u8();
            r.finish();
            if (authRequired) {
                if (options.username == null) {
                    throw new VaziError(1010, "server requires AUTH but no username was given");
                }
                byte[] auth = new Writer().str(options.username)
                        .str(options.password == null ? "" : options.password).build();
                Reader ar = new Reader(client.request(AUTH, auth, AUTH_OK));
                client.username = ar.str();
                client.role = roleName(ar.u8());
                client.pinnedRevision = ar.optU64();
                client.leaseId = ar.optU64();
                ar.finish();
            } else {
                client.username = "anonymous";
                client.role = roleName(roleCode);
                client.pinnedRevision = pinned;
                client.leaseId = lease;
            }
            return client;
        } catch (IOException | RuntimeException e) {
            socket.close();
            throw e;
        }
    }

    private static String roleName(int code) {
        return switch (code) {
            case 1 -> "admin";
            case 2 -> "readwrite";
            case 3 -> "readonly";
            default -> null;
        };
    }

    private record Frame(int type, byte[] payload) {}

    private Frame readFrame() throws IOException {
        byte[] header = in.readNBytes(12);
        if (header.length < 12) {
            throw new VaziError(1012, "connection closed by server");
        }
        if (!"EVP1".equals(new String(header, 0, 4, StandardCharsets.US_ASCII))) {
            throw new VaziError(1012, "bad frame magic (not VZP/1)");
        }
        if (header[4] != PROTOCOL_VERSION) {
            throw new VaziError(1004, "unsupported VZP frame version " + header[4]);
        }
        int length = ByteBuffer.wrap(header, 8, 4).getInt();
        if (length < 0 || length > maxFrame) {
            throw new VaziError(1012, "frame payload " + length + " exceeds max_frame " + maxFrame);
        }
        byte[] payload = in.readNBytes(length);
        byte[] crcBytes = in.readNBytes(4);
        if (payload.length < length || crcBytes.length < 4) {
            throw new VaziError(1012, "connection closed by server");
        }
        CRC32 crc = new CRC32();
        crc.update(header);
        crc.update(payload);
        if ((int) crc.getValue() != ByteBuffer.wrap(crcBytes).getInt()) {
            throw new VaziError(1012, "frame CRC32 mismatch");
        }
        return new Frame(header[5] & 0xff, payload);
    }

    private static VaziError decodeError(byte[] payload) throws VaziError {
        Reader r = new Reader(payload);
        int code = (int) r.u32();
        return new VaziError(code, r.str());
    }

    private byte[] expect(int... types) throws IOException {
        Frame frame = readFrame();
        if (frame.type() == ERROR) {
            throw decodeError(frame.payload());
        }
        for (int t : types) {
            if (frame.type() == t) {
                return frame.payload();
            }
        }
        throw new VaziError(1012, "unexpected message type " + frame.type());
    }

    private void send(int msgType, byte[] payload) throws IOException {
        if (closed) {
            throw new VaziError(1012, "client is closed");
        }
        out.write(encodeFrame(msgType, payload));
        out.flush();
    }

    private byte[] request(int msgType, byte[] payload, int expected) throws IOException {
        send(msgType, payload);
        return expect(expected);
    }

    private QueryResult readResult() throws IOException {
        Reader r = new Reader(expect(RESULT_BEGIN));
        long ncols = r.u32();
        List<String> columns = new ArrayList<>();
        for (long i = 0; i < ncols; i++) {
            columns.add(r.str());
        }
        r.finish();
        List<List<Object>> rows = new ArrayList<>();
        while (true) {
            Frame frame = readFrame();
            if (frame.type() == ERROR) {
                throw decodeError(frame.payload());
            }
            Reader fr = new Reader(frame.payload());
            if (frame.type() == ROW_BATCH) {
                long n = fr.u32();
                for (long i = 0; i < n; i++) {
                    rows.add(fr.values());
                }
                fr.finish();
            } else if (frame.type() == RESULT_END) {
                long rowsAffected = fr.u64();
                String message = fr.str();
                long totalRows = fr.u64();
                Long pinned = fr.optU64();
                fr.finish();
                if (totalRows != rows.size()) {
                    throw new VaziError(1012, "result row count mismatch: streamed "
                            + rows.size() + ", RESULT_END says " + totalRows);
                }
                if (pinned != null) {
                    pinnedRevision = pinned;
                }
                return new QueryResult(columns, rows, rowsAffected, message, pinned);
            } else {
                throw new VaziError(1012, "unexpected message type " + frame.type() + " in result stream");
            }
        }
    }

    private void ok(int msgType, byte[] payload) throws IOException {
        Reader r = new Reader(request(msgType, payload, OK));
        r.str();
        r.u64();
        Long pinned = r.optU64();
        inTransaction = r.bool();
        r.finish();
        if (pinned != null) {
            pinnedRevision = pinned;
        }
    }

    /** Run SQL with typed parameters (? / $1 placeholders). */
    public synchronized QueryResult query(String sql, Object... params) throws IOException {
        send(QUERY, new Writer().str(sql).values(java.util.Arrays.asList(params)).build());
        return readResult();
    }

    public final class PreparedStatement implements AutoCloseable {
        public final long id;
        public final long paramCount;
        public final String sql;

        private PreparedStatement(long id, long paramCount, String sql) {
            this.id = id;
            this.paramCount = paramCount;
            this.sql = sql;
        }

        public QueryResult execute(Object... params) throws IOException {
            synchronized (VaziClient.this) {
                send(EXECUTE, new Writer().u64(id)
                        .values(java.util.Arrays.asList(params)).build());
                return readResult();
            }
        }

        @Override
        public void close() throws IOException {
            synchronized (VaziClient.this) {
                ok(CLOSE_PREPARED, new Writer().u64(id).build());
            }
        }
    }

    public synchronized PreparedStatement prepare(String sql) throws IOException {
        Reader r = new Reader(request(PREPARE, new Writer().str(sql).build(), PREPARED));
        long id = r.u64();
        long count = r.u32();
        r.finish();
        return new PreparedStatement(id, count, sql);
    }

    public synchronized void begin(Isolation isolation) throws IOException {
        ok(BEGIN, new byte[]{(byte) isolation.code});
    }

    public synchronized void commit() throws IOException {
        ok(COMMIT, new byte[0]);
    }

    public synchronized void rollback() throws IOException {
        ok(ROLLBACK, new byte[0]);
    }

    /** Run fn in a transaction: commit on success, rollback on error. */
    public <T> T transaction(Isolation isolation, Callable<T> fn) throws Exception {
        begin(isolation);
        T result;
        try {
            result = fn.call();
        } catch (Exception e) {
            try {
                rollback();
            } catch (IOException ignored) {
                // original error wins
            }
            throw e;
        }
        commit();
        return result;
    }

    /** Heartbeat: renews the session lease server-side. */
    public synchronized void ping() throws IOException {
        long nonce = System.currentTimeMillis() * 1000L;
        Reader r = new Reader(request(PING, new Writer().u64(nonce).build(), PONG));
        long echoed = r.u64();
        Long pinned = r.optU64();
        Long lease = r.optU64();
        r.finish();
        if (echoed != nonce) {
            throw new VaziError(1012, "PONG nonce mismatch");
        }
        if (pinned != null) {
            pinnedRevision = pinned;
        }
        if (lease != null) {
            leaseId = lease;
        }
    }

    @Override
    public synchronized void close() throws IOException {
        if (closed) {
            return;
        }
        closed = true;
        try {
            socket.setSoTimeout(1000);
            out.write(encodeFrame(BYE, new byte[0]));
            out.flush();
            readFrame();
        } catch (IOException ignored) {
            // best-effort BYE
        } finally {
            socket.close();
        }
    }
}
