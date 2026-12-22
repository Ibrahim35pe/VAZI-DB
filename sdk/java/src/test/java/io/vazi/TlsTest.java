package io.vazi;

// TLS tests: a fake VZP server behind a real TLS listener with a
// self-signed certificate shaped like the server's generated dev
// cert (CA:FALSE, SAN localhost/127.0.0.1; test-only key, valid to
// 2036). The client must accept it only when pinned via tlsCaPath,
// and reject a wrong CA, a wrong server name, and plaintext.

import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyFactory;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.security.spec.PKCS8EncodedKeySpec;
import java.util.Base64;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLServerSocket;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TlsTest {
    private static final String SERVER_CERT = """
            -----BEGIN CERTIFICATE-----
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
            -----END CERTIFICATE-----
            """;
    private static final String SERVER_KEY = """
            -----BEGIN PRIVATE KEY-----
            MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgj5RUXN0x9Oi8Nis5
            ASvpQAWwIQvFB4R9A527/Y2WKGShRANCAAR39jU46DYUYd30BjOmc2dJUc83TMf8
            5faJChVQIeBRszoB7tf1nK5Mn21yOmN1V2HQS8VXbN/JHcllWgSLwEQx
            -----END PRIVATE KEY-----
            """;
    private static final String WRONG_CERT = """
            -----BEGIN CERTIFICATE-----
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
            -----END CERTIFICATE-----
            """;

    @TempDir
    Path tempDir;

    private static Certificate parseCert(String pem) throws Exception {
        return CertificateFactory.getInstance("X.509").generateCertificate(
                new ByteArrayInputStream(pem.getBytes(StandardCharsets.US_ASCII)));
    }

    private static PrivateKey parseKey(String pem) throws Exception {
        String base64 = pem.replaceAll("-----[A-Z ]+-----", "").replaceAll("\\s", "");
        byte[] der = Base64.getDecoder().decode(base64);
        return KeyFactory.getInstance("EC")
                .generatePrivate(new PKCS8EncodedKeySpec(der));
    }

    /** Fake VZP server (HELLO_OK/PONG/BYE_OK) behind TLS. */
    private int startFakeTlsServer() throws Exception {
        char[] password = "test-only".toCharArray();
        KeyStore keyStore = KeyStore.getInstance("PKCS12");
        keyStore.load(null, null);
        keyStore.setKeyEntry("server", parseKey(SERVER_KEY), password,
                new Certificate[]{parseCert(SERVER_CERT)});
        KeyManagerFactory keyManagers = KeyManagerFactory.getInstance(
                KeyManagerFactory.getDefaultAlgorithm());
        keyManagers.init(keyStore, password);
        SSLContext context = SSLContext.getInstance("TLS");
        context.init(keyManagers.getKeyManagers(), null, null);
        SSLServerSocket listener = (SSLServerSocket) context
                .getServerSocketFactory().createServerSocket(0, 50,
                        java.net.InetAddress.getByName("127.0.0.1"));
        Thread acceptThread = new Thread(() -> {
            while (!listener.isClosed()) {
                try {
                    Socket socket = listener.accept();
                    Thread handler = new Thread(() -> serve(socket));
                    handler.setDaemon(true);
                    handler.start();
                } catch (IOException e) {
                    return;
                }
            }
        });
        acceptThread.setDaemon(true);
        acceptThread.start();
        return listener.getLocalPort();
    }

    private static void serve(Socket socket) {
        try (socket) {
            DataInputStream in = new DataInputStream(socket.getInputStream());
            OutputStream out = socket.getOutputStream();
            while (true) {
                byte[] header = in.readNBytes(12);
                if (header.length < 12) {
                    return;
                }
                int length = ByteBuffer.wrap(header, 8, 4).getInt();
                byte[] payload = in.readNBytes(length);
                in.readNBytes(4); // CRC
                switch (header[5]) {
                    case 1 -> out.write(VaziClient.encodeFrame(101, helloOk()));
                    case 9 -> {
                        long nonce = ByteBuffer.wrap(payload).getLong();
                        ByteArrayOutputStream pong = new ByteArrayOutputStream();
                        pong.writeBytes(ByteBuffer.allocate(8).putLong(nonce).array());
                        pong.write(0); // pinnedRevision: none
                        pong.write(0); // leaseId: none
                        out.write(VaziClient.encodeFrame(108, pong.toByteArray()));
                    }
                    case 10 -> {
                        out.write(VaziClient.encodeFrame(110, new byte[0]));
                        out.flush();
                        return;
                    }
                    default -> {
                        return;
                    }
                }
                out.flush();
            }
        } catch (IOException ignored) {
            // Handshake/plaintext failures land here; the client
            // side asserts the rejection.
        }
    }

    private static byte[] helloOk() {
        ByteArrayOutputStream buf = new ByteArrayOutputStream();
        buf.writeBytes(ByteBuffer.allocate(2).putShort((short) 1).array());
        writeString(buf, "vazi");
        writeString(buf, "0.1.0");
        writeString(buf, "default");
        buf.write(0); // activeRevision: none
        buf.write(0); // authRequired: false
        buf.writeBytes(ByteBuffer.allocate(4)
                .putInt(160 * 1024 * 1024).array());
        buf.write(0); // pinnedRevision: none
        buf.write(0); // leaseId: none
        buf.write(1); // role: admin
        return buf.toByteArray();
    }

    private static void writeString(ByteArrayOutputStream buf, String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        buf.writeBytes(ByteBuffer.allocate(4).putInt(bytes.length).array());
        buf.writeBytes(bytes);
    }

    private Path writePem(String name, String pem) throws IOException {
        Path path = tempDir.resolve(name);
        Files.writeString(path, pem);
        return path;
    }

    private VaziClient.ConnectOptions options(int port, Path caPath) {
        VaziClient.ConnectOptions options = new VaziClient.ConnectOptions();
        options.host = "localhost";
        options.port = port;
        options.timeoutMillis = 5_000;
        options.tlsCaPath = caPath == null ? null : caPath.toString();
        return options;
    }

    @Test
    void tlsPinnedSelfSigned() throws Exception {
        int port = startFakeTlsServer();
        Path caPath = writePem("cert.pem", SERVER_CERT);
        try (VaziClient client = VaziClient.connect(options(port, caPath))) {
            client.ping();
        }
        // IP host with explicit server-name override also verifies.
        VaziClient.ConnectOptions byIp = options(port, caPath);
        byIp.host = "127.0.0.1";
        byIp.tlsServerName = "localhost";
        try (VaziClient client = VaziClient.connect(byIp)) {
            client.ping();
        }
    }

    @Test
    void tlsRejectsWrongCaAndNameAndPlaintext() throws Exception {
        int port = startFakeTlsServer();
        Path caPath = writePem("cert.pem", SERVER_CERT);
        Path wrongCaPath = writePem("wrong.pem", WRONG_CERT);

        assertThrows(IOException.class,
                () -> VaziClient.connect(options(port, wrongCaPath)));

        VaziClient.ConnectOptions wrongName = options(port, caPath);
        wrongName.tlsServerName = "wrong.example";
        assertThrows(IOException.class, () -> VaziClient.connect(wrongName));

        assertThrows(IOException.class,
                () -> VaziClient.connect(options(port, null)));

        assertThrows(IOException.class, () -> VaziClient.connect(
                options(port, tempDir.resolve("missing.pem"))));

        // A server name alone must never silently mean plaintext.
        VaziClient.ConnectOptions nameOnly = options(port, null);
        nameOnly.tlsServerName = "localhost";
        assertThrows(IOException.class, () -> VaziClient.connect(nameOnly));

        Path garbage = writePem("garbage.pem", "not a pem");
        assertThrows(IOException.class,
                () -> VaziClient.connect(options(port, garbage)));
    }
}
