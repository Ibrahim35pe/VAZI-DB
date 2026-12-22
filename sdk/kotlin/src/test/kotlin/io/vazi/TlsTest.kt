package io.vazi

// TLS tests: a fake VZP server behind a real TLS listener with a
// self-signed certificate shaped like the server's generated dev
// cert (CA:FALSE, SAN localhost/127.0.0.1; test-only key, valid to
// 2036). The client must accept it only when pinned via tlsCaPath,
// and reject a wrong CA, a wrong server name, and plaintext.

import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.io.DataInputStream
import java.io.IOException
import java.net.InetAddress
import java.net.Socket
import java.nio.ByteBuffer
import java.nio.file.Files
import java.nio.file.Path
import java.security.KeyFactory
import java.security.KeyStore
import java.security.PrivateKey
import java.security.cert.Certificate
import java.security.cert.CertificateFactory
import java.security.spec.PKCS8EncodedKeySpec
import java.util.Base64
import javax.net.ssl.KeyManagerFactory
import javax.net.ssl.SSLContext
import javax.net.ssl.SSLServerSocket
import kotlin.test.Test
import kotlin.test.assertFailsWith
import org.junit.jupiter.api.io.TempDir

class TlsTest {
    @TempDir
    lateinit var tempDir: Path

    private fun parseCert(pem: String): Certificate =
        CertificateFactory.getInstance("X.509").generateCertificate(
            ByteArrayInputStream(pem.toByteArray(Charsets.US_ASCII))
        )

    private fun parseKey(pem: String): PrivateKey {
        val base64 = pem.replace(Regex("-----[A-Z ]+-----"), "")
            .replace(Regex("\\s"), "")
        val der = Base64.getDecoder().decode(base64)
        return KeyFactory.getInstance("EC")
            .generatePrivate(PKCS8EncodedKeySpec(der))
    }

    /** Fake VZP server (HELLO_OK/PONG/BYE_OK) behind TLS. */
    private fun startFakeTlsServer(): Int {
        val password = "test-only".toCharArray()
        val keyStore = KeyStore.getInstance("PKCS12")
        keyStore.load(null, null)
        keyStore.setKeyEntry(
            "server", parseKey(SERVER_KEY), password,
            arrayOf(parseCert(SERVER_CERT))
        )
        val keyManagers = KeyManagerFactory.getInstance(
            KeyManagerFactory.getDefaultAlgorithm()
        )
        keyManagers.init(keyStore, password)
        val context = SSLContext.getInstance("TLS")
        context.init(keyManagers.keyManagers, null, null)
        val listener = context.serverSocketFactory.createServerSocket(
            0, 50, InetAddress.getByName("127.0.0.1")
        ) as SSLServerSocket
        Thread {
            while (!listener.isClosed) {
                try {
                    val socket = listener.accept()
                    Thread { serve(socket) }.apply { isDaemon = true }.start()
                } catch (e: IOException) {
                    break
                }
            }
        }.apply { isDaemon = true }.start()
        return listener.localPort
    }

    private fun serve(socket: Socket) {
        try {
            socket.use {
                val input = DataInputStream(it.getInputStream())
                val output = it.getOutputStream()
                while (true) {
                    val header = input.readNBytes(12)
                    if (header.size < 12) return
                    val length = ByteBuffer.wrap(header, 8, 4).int
                    val payload = input.readNBytes(length)
                    input.readNBytes(4) // CRC
                    when (header[5].toInt()) {
                        1 -> output.write(
                            VaziClient.encodeFrame(101, helloOk())
                        )
                        9 -> {
                            val nonce = ByteBuffer.wrap(payload).long
                            val pong = ByteArrayOutputStream()
                            pong.write(
                                ByteBuffer.allocate(8).putLong(nonce).array()
                            )
                            pong.write(0) // pinnedRevision: none
                            pong.write(0) // leaseId: none
                            output.write(
                                VaziClient.encodeFrame(108, pong.toByteArray())
                            )
                        }
                        10 -> {
                            output.write(
                                VaziClient.encodeFrame(110, ByteArray(0))
                            )
                            output.flush()
                            return
                        }
                        else -> return
                    }
                    output.flush()
                }
            }
        } catch (e: IOException) {
            // Handshake/plaintext failures land here; the client
            // side asserts the rejection.
        }
    }

    private fun helloOk(): ByteArray {
        val buf = ByteArrayOutputStream()
        buf.write(ByteBuffer.allocate(2).putShort(1).array())
        writeString(buf, "vazi")
        writeString(buf, "0.1.0")
        writeString(buf, "default")
        buf.write(0) // activeRevision: none
        buf.write(0) // authRequired: false
        buf.write(ByteBuffer.allocate(4).putInt(160 * 1024 * 1024).array())
        buf.write(0) // pinnedRevision: none
        buf.write(0) // leaseId: none
        buf.write(1) // role: admin
        return buf.toByteArray()
    }

    private fun writeString(buf: ByteArrayOutputStream, value: String) {
        val bytes = value.toByteArray(Charsets.UTF_8)
        buf.write(ByteBuffer.allocate(4).putInt(bytes.size).array())
        buf.write(bytes)
    }

    private fun writePem(name: String, pem: String): Path {
        val path = tempDir.resolve(name)
        Files.writeString(path, pem)
        return path
    }

    private fun options(port: Int, caPath: Path?): VaziClient.ConnectOptions =
        VaziClient.ConnectOptions(
            host = "localhost",
            port = port,
            timeoutMillis = 5_000,
            tlsCaPath = caPath?.toString()
        )

    @Test
    fun tlsPinnedSelfSigned() {
        val port = startFakeTlsServer()
        val caPath = writePem("cert.pem", SERVER_CERT)
        VaziClient.connect(options(port, caPath)).use { it.ping() }
        // IP host with explicit server-name override also verifies.
        VaziClient.connect(
            options(port, caPath).copy(
                host = "127.0.0.1", tlsServerName = "localhost"
            )
        ).use { it.ping() }
    }

    @Test
    fun tlsRejectsWrongCaAndNameAndPlaintext() {
        val port = startFakeTlsServer()
        val caPath = writePem("cert.pem", SERVER_CERT)
        val wrongCaPath = writePem("wrong.pem", WRONG_CERT)

        assertFailsWith<IOException> {
            VaziClient.connect(options(port, wrongCaPath))
        }
        assertFailsWith<IOException> {
            VaziClient.connect(
                options(port, caPath).copy(tlsServerName = "wrong.example")
            )
        }
        assertFailsWith<IOException> {
            VaziClient.connect(options(port, null))
        }
        assertFailsWith<IOException> {
            VaziClient.connect(options(port, tempDir.resolve("missing.pem")))
        }
        // A server name alone must never silently mean plaintext.
        assertFailsWith<IOException> {
            VaziClient.connect(
                options(port, null).copy(tlsServerName = "localhost")
            )
        }
        val garbage = writePem("garbage.pem", "not a pem")
        assertFailsWith<IOException> {
            VaziClient.connect(options(port, garbage))
        }
    }

    companion object {
        private const val SERVER_CERT = """-----BEGIN CERTIFICATE-----
MIIBujCCAWCgAwIBAgIUNYWIs7wSkZ4dbDF7x7yCMtb9WPUwCgYIKoZIzj0EAwIw
FDESMBAGA1UEAwwJbG9jYWxob3N0MB4XDTI2MTIyMjAwMjcyNloXDTM2MTIxOTAw
MjcyNlowFDESMBAGA1UEAwwJbG9jYWxob3N0MFkwEwYHKoZIzj0CAQYIKoZIzj0D
AQcDQgAEd/Y1OOg2FGHd9AYzpnNnSVHPN0zH/OX2iQoVUCHgUbM6Ae7X9ZyuTJ9t
cjpjdVdh0EvFV2zfyR3JZVoEi8BEMaOBjzCBjDAdBgNVHQ4EFgQU4b9ZDO/U8C8O
9TLUuqcuf76zNlowHwYDVR0jBBgwFoAU4b9ZDO/U8C8O9TLUuqcuf76zNlowLAYD
VR0RBCUwI4IJbG9jYWxob3N0hwR/AAABhxAAAAAAAAAAAAAAAAAAAAABMAwGA1Ud
EwEB/wQCMAAwDgYDVR0PAQH/BAQDAgeAMAoGCCqGSM49BAMCA0gAMEUCIQD6FlmR
uA5hGNtttmhLehXS+l0iVTgT8XQaVb2SYOmExgIgWGR4AJK35t5XfCTD9eZQam0m
Kb71SbZSldhaxmoJgcI=
-----END CERTIFICATE-----"""
        private const val SERVER_KEY = """-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgj5RUXN0x9Oi8Nis5
ASvpQAWwIQvFB4R9A527/Y2WKGShRANCAAR39jU46DYUYd30BjOmc2dJUc83TMf8
5faJChVQIeBRszoB7tf1nK5Mn21yOmN1V2HQS8VXbN/JHcllWgSLwEQx
-----END PRIVATE KEY-----"""
        private const val WRONG_CERT = """-----BEGIN CERTIFICATE-----
MIIBujCCAWCgAwIBAgIUf9lkVzHFkcwemcrxfOb3ADJ5cnMwCgYIKoZIzj0EAwIw
FDESMBAGA1UEAwwJbG9jYWxob3N0MB4XDTI2MTIyMjAwMjcyNloXDTM2MTIxOTAw
MjcyNlowFDESMBAGA1UEAwwJbG9jYWxob3N0MFkwEwYHKoZIzj0CAQYIKoZIzj0D
AQcDQgAEhFNHGMjVSRlxn4w7BUXJECW9n5G+pFQEBeX2YTQ/7XlPSnx4dZyGd0TN
1bEzGYD2gqISeTCYoy1HlvrfggGktaOBjzCBjDAdBgNVHQ4EFgQUZy3aKf8Ft/8A
flWsTheBiF2yPZAwHwYDVR0jBBgwFoAUZy3aKf8Ft/8AflWsTheBiF2yPZAwLAYD
VR0RBCUwI4IJbG9jYWxob3N0hwR/AAABhxAAAAAAAAAAAAAAAAAAAAABMAwGA1Ud
EwEB/wQCMAAwDgYDVR0PAQH/BAQDAgeAMAoGCCqGSM49BAMCA0gAMEUCIQDsVU5I
FTfFJ2iPeQo/zpBMm8aISK7B3zvQhNnHGZ1H4AIgVwmrEi2ps2AG1u8QlJtkHdAM
a/v6klhAa1MXlq/wl34=
-----END CERTIFICATE-----"""
    }
}
