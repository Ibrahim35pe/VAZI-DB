package io.vazi

// UNTESTED-NO-TOOLCHAIN: see Values.kt / README.md.

import java.io.ByteArrayOutputStream
import java.io.DataInputStream
import java.io.IOException
import java.net.InetSocketAddress
import java.net.Socket
import java.nio.ByteBuffer
import java.util.zip.CRC32

/**
 * VZP/1 client: one connection = one pinned session (revision + lease
 * + transaction). Requests are serialised. Plain TCP by default;
 * TLS with certificate verification via `tlsCaPath` (see
 * ConnectOptions).
 */
class VaziClient private constructor(
    private val socket: Socket,
    maxFrame: Int
) : AutoCloseable {

    class VaziError(val code: Int, message: String) :
        IOException("[VAZI-$code] $message")

    data class ConnectOptions(
        val host: String = "127.0.0.1",
        val port: Int = 7654,
        val database: String? = null,
        val username: String? = null,
        val password: String? = null,
        val schemaRevision: Long? = null,
        val clientName: String = "vazi-kotlin",
        val clientVersion: String = "3.0.0",
        val allowRetired: Boolean = false,
        val maxFrame: Int = DEFAULT_MAX_FRAME,
        val timeoutMillis: Int = 10_000,
        /**
         * CA bundle PEM path; when set, enables TLS (VZP over TLS)
         * verified against that bundle. For the server's generated
         * self-signed dev certificate, pass its cert.pem (pinning).
         * Null = plain TCP (default). There is no insecure /
         * skip-verify option.
         */
        val tlsCaPath: String? = null,
        /** Name verified against the certificate (and sent as SNI);
         *  null = host. */
        val tlsServerName: String? = null
    )

    data class QueryResult(
        val columns: List<String>,
        val rows: List<List<Any?>>,
        val rowsAffected: Long,
        val message: String,
        val pinnedRevision: Long?
    )

    enum class Isolation(val code: Int) {
        DEFAULT(0), READ_COMMITTED(1), REPEATABLE_READ(2), SERIALIZABLE(3)
    }

    private val input = DataInputStream(socket.getInputStream())
    private val output = socket.getOutputStream()
    private var maxFrame: Int = maxFrame
    private var closed = false

    var database: String? = null
        private set
    var serverName: String? = null
        private set
    var serverVersion: String? = null
        private set
    var negotiatedVersion: Int = 0
        private set
    var activeRevision: Long? = null
        private set
    var username: String? = null
        private set
    var role: String? = null
        private set
    var pinnedRevision: Long? = null
        private set
    var leaseId: Long? = null
        private set
    var inTransaction: Boolean = false
        private set

    private class Writer {
        val buf = ByteArrayOutputStream()
        fun u8(v: Int): Writer { buf.write(v); return this }
        fun bool(v: Boolean): Writer = u8(if (v) 1 else 0)
        fun u16(v: Int): Writer {
            buf.write(ByteBuffer.allocate(2).putShort(v.toShort()).array()); return this
        }
        fun u32(v: Long): Writer {
            buf.write(ByteBuffer.allocate(4).putInt(v.toInt()).array()); return this
        }
        fun u64(v: Long): Writer {
            buf.write(ByteBuffer.allocate(8).putLong(v).array()); return this
        }
        fun bytes(b: ByteArray): Writer { u32(b.size.toLong()); buf.write(b); return this }
        fun str(s: String): Writer = bytes(s.toByteArray(Charsets.UTF_8))
        fun optU64(v: Long?): Writer {
            if (v == null) return bool(false)
            bool(true)
            return u64(v)
        }
        fun values(vs: List<Any?>): Writer {
            u32(vs.size.toLong())
            for (v in vs) bytes(Values.encode(v))
            return this
        }
        fun build(): ByteArray = buf.toByteArray()
    }

    private class Reader(val buf: ByteArray) {
        var pos = 0
        fun take(n: Int): ByteArray {
            if (pos + n > buf.size) throw VaziError(1012, "truncated message payload")
            val s = buf.copyOfRange(pos, pos + n)
            pos += n
            return s
        }
        fun u8(): Int = take(1)[0].toInt() and 0xff
        fun bool(): Boolean {
            val v = u8()
            if (v > 1) throw VaziError(1012, "invalid bool byte $v")
            return v == 1
        }
        fun u16(): Int = ByteBuffer.wrap(take(2)).short.toInt() and 0xffff
        fun u32(): Long = ByteBuffer.wrap(take(4)).int.toLong() and 0xffffffffL
        fun u64(): Long = ByteBuffer.wrap(take(8)).long
        fun bytes(): ByteArray = take(u32().toInt())
        fun str(): String = String(bytes(), Charsets.UTF_8)
        fun optU64(): Long? = if (bool()) u64() else null
        fun values(): List<Any?> {
            val n = u32()
            val out = ArrayList<Any?>()
            for (i in 0 until n) {
                try {
                    out.add(Values.decode(bytes()))
                } catch (e: IllegalArgumentException) {
                    throw VaziError(1012, e.message ?: "bad value")
                }
            }
            return out
        }
        fun finish() {
            if (pos != buf.size) throw VaziError(1012, "trailing bytes in message payload")
        }
    }

    companion object {
        private const val PROTOCOL_VERSION = 1
        private const val DEFAULT_MAX_FRAME = 160 * 1024 * 1024
        private const val HELLO = 1
        private const val AUTH = 2
        private const val QUERY = 3
        private const val PREPARE = 4
        private const val EXECUTE = 5
        private const val BEGIN = 6
        private const val COMMIT = 7
        private const val ROLLBACK = 8
        private const val PING = 9
        private const val BYE = 10
        private const val CLOSE_PREPARED = 11
        private const val HELLO_OK = 101
        private const val AUTH_OK = 102
        private const val RESULT_BEGIN = 103
        private const val ROW_BATCH = 104
        private const val RESULT_END = 105
        private const val PREPARED = 106
        private const val OK = 107
        private const val PONG = 108
        private const val ERROR = 109

        internal fun encodeFrame(msgType: Int, payload: ByteArray): ByteArray {
            val frame = ByteArrayOutputStream()
            frame.write("EVP1".toByteArray(Charsets.US_ASCII))
            frame.write(PROTOCOL_VERSION)
            frame.write(msgType)
            frame.write(0)
            frame.write(0)
            frame.write(ByteBuffer.allocate(4).putInt(payload.size).array())
            frame.write(payload)
            val body = frame.toByteArray()
            val crc = CRC32()
            crc.update(body)
            frame.write(ByteBuffer.allocate(4).putInt(crc.value.toInt()).array())
            return frame.toByteArray()
        }

        private fun roleName(code: Int): String? = when (code) {
            1 -> "admin"
            2 -> "readwrite"
            3 -> "readonly"
            else -> null
        }

        /**
         * Wrap a connected socket in TLS, verifying the server
         * certificate against the CA bundle PEM at `tlsCaPath` (or
         * the pinned self-signed cert itself) and the server name
         * (`tlsServerName`, default host). Verification is always
         * on; the handshake completes before returning.
         */
        private fun wrapTls(socket: Socket, options: ConnectOptions): Socket {
            val trustStore = try {
                val store = java.security.KeyStore.getInstance(
                    java.security.KeyStore.getDefaultType()
                )
                store.load(null, null)
                val factory = java.security.cert.CertificateFactory
                    .getInstance("X.509")
                var count = 0
                java.io.FileInputStream(options.tlsCaPath).use { input ->
                    for (cert in factory.generateCertificates(input)) {
                        store.setCertificateEntry("vazi-ca-${count++}", cert)
                    }
                }
                if (count == 0) {
                    throw VaziError(
                        1012,
                        "no CERTIFICATE block in TLS CA bundle ${options.tlsCaPath}"
                    )
                }
                store
            } catch (e: VaziError) {
                throw e
            } catch (e: Exception) {
                throw VaziError(
                    1012,
                    "cannot read TLS CA bundle ${options.tlsCaPath}: ${e.message}"
                )
            }
            val context = try {
                val trustManagers = javax.net.ssl.TrustManagerFactory.getInstance(
                    javax.net.ssl.TrustManagerFactory.getDefaultAlgorithm()
                )
                trustManagers.init(trustStore)
                javax.net.ssl.SSLContext.getInstance("TLS").apply {
                    init(null, trustManagers.trustManagers, null)
                }
            } catch (e: Exception) {
                throw VaziError(1012, "TLS setup failed: ${e.message}")
            }
            val serverName = options.tlsServerName
                ?.takeIf { it.isNotEmpty() } ?: options.host
            val tls = context.socketFactory.createSocket(
                socket, serverName, options.port, true
            ) as javax.net.ssl.SSLSocket
            val parameters = tls.sslParameters
            // Hostname verification against serverName (HTTPS rules).
            parameters.endpointIdentificationAlgorithm = "HTTPS"
            parameters.protocols = arrayOf("TLSv1.3", "TLSv1.2")
            tls.sslParameters = parameters
            tls.soTimeout = options.timeoutMillis
            tls.startHandshake()
            return tls
        }

        fun connect(options: ConnectOptions = ConnectOptions()): VaziClient {
            if (options.tlsCaPath == null &&
                !options.tlsServerName.isNullOrEmpty()
            ) {
                // A server name alone must never silently mean plaintext.
                throw VaziError(
                    1012,
                    "tlsServerName is set but tlsCaPath is not: TLS " +
                        "needs a CA bundle (plain TCP is the default)"
                )
            }
            // Try every resolved address (e.g. localhost may resolve
            // to ::1 first while the server listens on 127.0.0.1
            // only), like the Go/Dart SDKs' dialers.
            var socket: Socket? = null
            var lastError: IOException? = null
            for (address in java.net.InetAddress.getAllByName(options.host)) {
                val candidate = Socket()
                try {
                    candidate.connect(
                        InetSocketAddress(address, options.port),
                        options.timeoutMillis
                    )
                    socket = candidate
                    break
                } catch (e: IOException) {
                    lastError = e
                    candidate.close()
                }
            }
            var connected = socket ?: throw (lastError
                ?: VaziError(1012, "cannot resolve ${options.host}"))
            connected.soTimeout = options.timeoutMillis
            if (options.tlsCaPath != null) {
                try {
                    connected = wrapTls(connected, options)
                } catch (e: Exception) {
                    connected.close()
                    throw e
                }
            }
            val client = VaziClient(connected, options.maxFrame)
            try {
                val hello = Writer().u16(1).u16(1)
                    .str(options.database ?: "")
                    .optU64(options.schemaRevision)
                    .str(options.clientName).str(options.clientVersion)
                    .bool(options.allowRetired).build()
                val r = Reader(client.request(HELLO, hello, HELLO_OK))
                client.negotiatedVersion = r.u16()
                client.serverName = r.str()
                client.serverVersion = r.str()
                client.database = r.str()
                client.activeRevision = r.optU64()
                val authRequired = r.bool()
                client.maxFrame = minOf(client.maxFrame, r.u32().toInt())
                val pinned = r.optU64()
                val lease = r.optU64()
                val roleCode = r.u8()
                r.finish()
                if (authRequired) {
                    val user = options.username
                        ?: throw VaziError(1010, "server requires AUTH but no username was given")
                    val auth = Writer().str(user).str(options.password ?: "").build()
                    val ar = Reader(client.request(AUTH, auth, AUTH_OK))
                    client.username = ar.str()
                    client.role = roleName(ar.u8())
                    client.pinnedRevision = ar.optU64()
                    client.leaseId = ar.optU64()
                    ar.finish()
                } else {
                    client.username = "anonymous"
                    client.role = roleName(roleCode)
                    client.pinnedRevision = pinned
                    client.leaseId = lease
                }
                return client
            } catch (e: Exception) {
                connected.close()
                throw e
            }
        }
    }

    private class Frame(val type: Int, val payload: ByteArray)

    private fun readFrame(): Frame {
        val header = input.readNBytes(12)
        if (header.size < 12) throw VaziError(1012, "connection closed by server")
        if (String(header, 0, 4, Charsets.US_ASCII) != "EVP1") {
            throw VaziError(1012, "bad frame magic (not VZP/1)")
        }
        if (header[4].toInt() != PROTOCOL_VERSION) {
            throw VaziError(1004, "unsupported VZP frame version ${header[4]}")
        }
        val length = ByteBuffer.wrap(header, 8, 4).int
        if (length < 0 || length > maxFrame) {
            throw VaziError(1012, "frame payload $length exceeds max_frame $maxFrame")
        }
        val payload = input.readNBytes(length)
        val crcBytes = input.readNBytes(4)
        if (payload.size < length || crcBytes.size < 4) {
            throw VaziError(1012, "connection closed by server")
        }
        val crc = CRC32()
        crc.update(header)
        crc.update(payload)
        if (crc.value.toInt() != ByteBuffer.wrap(crcBytes).int) {
            throw VaziError(1012, "frame CRC32 mismatch")
        }
        return Frame(header[5].toInt() and 0xff, payload)
    }

    private fun decodeError(payload: ByteArray): VaziError {
        val r = Reader(payload)
        return VaziError(r.u32().toInt(), r.str())
    }

    private fun expect(vararg types: Int): ByteArray {
        val frame = readFrame()
        if (frame.type == ERROR) throw decodeError(frame.payload)
        if (frame.type in types) return frame.payload
        throw VaziError(1012, "unexpected message type ${frame.type}")
    }

    private fun send(msgType: Int, payload: ByteArray) {
        if (closed) throw VaziError(1012, "client is closed")
        output.write(encodeFrame(msgType, payload))
        output.flush()
    }

    private fun request(msgType: Int, payload: ByteArray, expected: Int): ByteArray {
        send(msgType, payload)
        return expect(expected)
    }

    private fun readResult(): QueryResult {
        val r = Reader(expect(RESULT_BEGIN))
        val ncols = r.u32()
        val columns = ArrayList<String>()
        for (i in 0 until ncols) columns.add(r.str())
        r.finish()
        val rows = ArrayList<List<Any?>>()
        while (true) {
            val frame = readFrame()
            if (frame.type == ERROR) throw decodeError(frame.payload)
            val fr = Reader(frame.payload)
            when (frame.type) {
                ROW_BATCH -> {
                    val n = fr.u32()
                    for (i in 0 until n) rows.add(fr.values())
                    fr.finish()
                }
                RESULT_END -> {
                    val rowsAffected = fr.u64()
                    val message = fr.str()
                    val totalRows = fr.u64()
                    val pinned = fr.optU64()
                    fr.finish()
                    if (totalRows != rows.size.toLong()) {
                        throw VaziError(
                            1012,
                            "result row count mismatch: streamed ${rows.size}, RESULT_END says $totalRows"
                        )
                    }
                    if (pinned != null) pinnedRevision = pinned
                    return QueryResult(columns, rows, rowsAffected, message, pinned)
                }
                else -> throw VaziError(
                    1012, "unexpected message type ${frame.type} in result stream"
                )
            }
        }
    }

    private fun ok(msgType: Int, payload: ByteArray) {
        val r = Reader(request(msgType, payload, OK))
        r.str()
        r.u64()
        val pinned = r.optU64()
        inTransaction = r.bool()
        r.finish()
        if (pinned != null) pinnedRevision = pinned
    }

    /** Run SQL with typed parameters (? / $1 placeholders). */
    @Synchronized
    fun query(sql: String, vararg params: Any?): QueryResult {
        send(QUERY, Writer().str(sql).values(params.toList()).build())
        return readResult()
    }

    inner class PreparedStatement internal constructor(
        val id: Long,
        val paramCount: Long,
        val sql: String
    ) : AutoCloseable {
        fun execute(vararg params: Any?): QueryResult {
            synchronized(this@VaziClient) {
                send(EXECUTE, Writer().u64(id).values(params.toList()).build())
                return readResult()
            }
        }

        override fun close() {
            synchronized(this@VaziClient) {
                ok(CLOSE_PREPARED, Writer().u64(id).build())
            }
        }
    }

    @Synchronized
    fun prepare(sql: String): PreparedStatement {
        val r = Reader(request(PREPARE, Writer().str(sql).build(), PREPARED))
        val id = r.u64()
        val count = r.u32()
        r.finish()
        return PreparedStatement(id, count, sql)
    }

    @Synchronized
    fun begin(isolation: Isolation = Isolation.DEFAULT) {
        ok(BEGIN, byteArrayOf(isolation.code.toByte()))
    }

    @Synchronized
    fun commit() = ok(COMMIT, ByteArray(0))

    @Synchronized
    fun rollback() = ok(ROLLBACK, ByteArray(0))

    /** Run block in a transaction: commit on success, rollback on error. */
    fun <T> transaction(
        isolation: Isolation = Isolation.DEFAULT,
        block: (VaziClient) -> T
    ): T {
        begin(isolation)
        val result: T
        try {
            result = block(this)
        } catch (e: Exception) {
            try {
                rollback()
            } catch (ignored: IOException) {
                // original error wins
            }
            throw e
        }
        commit()
        return result
    }

    /** Heartbeat: renews the session lease server-side. */
    @Synchronized
    fun ping() {
        val nonce = System.currentTimeMillis() * 1000L
        val r = Reader(request(PING, Writer().u64(nonce).build(), PONG))
        val echoed = r.u64()
        val pinned = r.optU64()
        val lease = r.optU64()
        r.finish()
        if (echoed != nonce) throw VaziError(1012, "PONG nonce mismatch")
        if (pinned != null) pinnedRevision = pinned
        if (lease != null) leaseId = lease
    }

    @Synchronized
    override fun close() {
        if (closed) return
        closed = true
        try {
            socket.soTimeout = 1000
            output.write(encodeFrame(BYE, ByteArray(0)))
            output.flush()
            readFrame()
        } catch (ignored: IOException) {
            // best-effort BYE
        } finally {
            socket.close()
        }
    }
}
