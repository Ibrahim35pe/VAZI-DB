// TLS tests: a fake VZP server behind a real TLS listener with a
// self-signed certificate shaped like the server's generated dev
// cert (CA:FALSE, SAN localhost/127.0.0.1; test-only key, valid to
// 2036). The client must accept it only when pinned via tlsCaPath,
// and reject a wrong CA, a wrong server name, and plaintext.
//
// The fake server uses OpenSSL directly, so it runs on Linux (CI).
// On Apple platforms the NWConnection/Security path has no fake
// server here and is static-review only — the test skips loudly.

import Foundation
import XCTest
@testable import Vazi
#if os(Linux)
import Glibc
import CVaziOpenSSL
#endif

final class TlsTests: XCTestCase {
    private static let serverCert = """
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
"""
    private static let serverKey = """
-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgj5RUXN0x9Oi8Nis5
ASvpQAWwIQvFB4R9A527/Y2WKGShRANCAAR39jU46DYUYd30BjOmc2dJUc83TMf8
5faJChVQIeBRszoB7tf1nK5Mn21yOmN1V2HQS8VXbN/JHcllWgSLwEQx
-----END PRIVATE KEY-----
"""
    private static let wrongCert = """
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
"""

#if os(Linux)
    private var tempDir: URL!
    private var listenFd: Int32 = -1
    private var serverContext: OpaquePointer?
    private var port: Int = 0

    override func setUpWithError() throws {
        tempDir = FileManager.default.temporaryDirectory
            .appendingPathComponent("vazi-swift-tls-\(UUID().uuidString)")
        try FileManager.default.createDirectory(
            at: tempDir, withIntermediateDirectories: true)
        let certPath = try writePem("server-cert.pem", Self.serverCert)
        let keyPath = try writePem("server-key.pem", Self.serverKey)
        guard let context = SSL_CTX_new(TLS_server_method()) else {
            throw VaziError(code: 1012, message: "SSL_CTX_new failed")
        }
        serverContext = context
        guard SSL_CTX_use_certificate_chain_file(context, certPath) == 1,
              SSL_CTX_use_PrivateKey_file(
                context, keyPath, SSL_FILETYPE_PEM) == 1 else {
            throw VaziError(code: 1012, message: "cannot load test cert/key")
        }
        listenFd = socket(AF_INET, Int32(SOCK_STREAM.rawValue), 0)
        var reuse: Int32 = 1
        setsockopt(
            listenFd, SOL_SOCKET, SO_REUSEADDR, &reuse,
            socklen_t(MemoryLayout<Int32>.size))
        var address = sockaddr_in()
        address.sin_family = sa_family_t(AF_INET)
        address.sin_port = 0
        address.sin_addr = in_addr(s_addr: inet_addr("127.0.0.1"))
        let bound = withUnsafePointer(to: &address) { pointer in
            pointer.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                bind(
                    listenFd, $0,
                    socklen_t(MemoryLayout<sockaddr_in>.size))
            }
        }
        guard bound == 0, listen(listenFd, 16) == 0 else {
            throw VaziError(code: 1012, message: "cannot bind fake server")
        }
        var actual = sockaddr_in()
        var length = socklen_t(MemoryLayout<sockaddr_in>.size)
        withUnsafeMutablePointer(to: &actual) { pointer in
            pointer.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                _ = getsockname(listenFd, $0, &length)
            }
        }
        port = Int(UInt16(bigEndian: actual.sin_port))
        let fd = listenFd
        let serveConnection: (Int32) -> Void = { [weak self] conn in
            self?.serve(conn)
        }
        Thread {
            while true {
                let conn = accept(fd, nil, nil)
                if conn < 0 { return }
                Thread { serveConnection(conn) }.start()
            }
        }.start()
    }

    override func tearDownWithError() throws {
        if listenFd >= 0 { Glibc.close(listenFd) }
        if let serverContext { SSL_CTX_free(serverContext) }
        try? FileManager.default.removeItem(at: tempDir)
    }

    /// Fake VZP server (HELLO_OK/PONG/BYE_OK) behind TLS.
    private func serve(_ conn: Int32) {
        guard let context = serverContext, let ssl = SSL_new(context)
        else {
            Glibc.close(conn)
            return
        }
        defer {
            SSL_free(ssl)
            Glibc.close(conn)
        }
        SSL_set_fd(ssl, conn)
        guard SSL_accept(ssl) == 1 else {
            // Rejected handshakes (wrong CA/plaintext) land here;
            // the client side asserts the rejection.
            return
        }
        while true {
            guard let header = readExact(ssl, 12) else { return }
            let length = Int(header[8]) << 24 | Int(header[9]) << 16
                | Int(header[10]) << 8 | Int(header[11])
            guard let payload = readExact(ssl, length),
                  readExact(ssl, 4) != nil else { return }
            switch header[5] {
            case 1:
                writeAll(ssl, VaziClient.encodeFrame(101, Self.helloOk()))
            case 9:
                writeAll(
                    ssl,
                    VaziClient.encodeFrame(
                        108, Array(payload[0..<8]) + [0, 0]))
            case 10:
                writeAll(ssl, VaziClient.encodeFrame(110, []))
                return
            default:
                return
            }
        }
    }

    private func readExact(
        _ ssl: OpaquePointer, _ count: Int
    ) -> [UInt8]? {
        var buffer = [UInt8](repeating: 0, count: count)
        var offset = 0
        while offset < count {
            let read = buffer.withUnsafeMutableBufferPointer { pointer in
                SSL_read(
                    ssl, pointer.baseAddress! + offset,
                    Int32(count - offset))
            }
            guard read > 0 else { return nil }
            offset += Int(read)
        }
        return buffer
    }

    private func writeAll(_ ssl: OpaquePointer, _ bytes: [UInt8]) {
        var offset = 0
        while offset < bytes.count {
            let written = bytes.withUnsafeBufferPointer { pointer in
                SSL_write(
                    ssl, pointer.baseAddress! + offset,
                    Int32(bytes.count - offset))
            }
            guard written > 0 else { return }
            offset += Int(written)
        }
    }

    private static func helloOk() -> [UInt8] {
        var buf: [UInt8] = []
        func u16(_ v: Int) { buf += [UInt8(v >> 8), UInt8(v & 0xff)] }
        func u32(_ v: Int) {
            buf += [
                UInt8((v >> 24) & 0xff), UInt8((v >> 16) & 0xff),
                UInt8((v >> 8) & 0xff), UInt8(v & 0xff),
            ]
        }
        func str(_ s: String) {
            let bytes = Array(s.utf8)
            u32(bytes.count)
            buf += bytes
        }
        u16(1)
        str("vazi")
        str("3.0.0")
        str("default")
        buf.append(0) // activeRevision: none
        buf.append(0) // authRequired: false
        u32(160 * 1024 * 1024)
        buf.append(0) // pinnedRevision: none
        buf.append(0) // leaseId: none
        buf.append(1) // role: admin
        return buf
    }

    private func writePem(_ name: String, _ pem: String) throws -> String {
        let path = tempDir.appendingPathComponent(name).path
        try pem.write(toFile: path, atomically: true, encoding: .utf8)
        return path
    }

    private func options(_ caPath: String?) -> ConnectOptions {
        var options = ConnectOptions()
        options.host = "localhost"
        options.port = port
        options.timeoutSeconds = 5
        options.tlsCaPath = caPath
        return options
    }

    func testTlsPinnedSelfSigned() throws {
        let caPath = try writePem("cert.pem", Self.serverCert)
        let client = try VaziClient.connect(options(caPath))
        try client.ping()
        client.close()

        // IP host with explicit server-name override also verifies.
        var byIp = options(caPath)
        byIp.host = "127.0.0.1"
        byIp.tlsServerName = "localhost"
        let client2 = try VaziClient.connect(byIp)
        try client2.ping()
        client2.close()
    }

    func testTlsRejectsWrongCaAndNameAndPlaintext() throws {
        let caPath = try writePem("cert.pem", Self.serverCert)
        let wrongCaPath = try writePem("wrong.pem", Self.wrongCert)

        XCTAssertThrowsError(
            try VaziClient.connect(options(wrongCaPath)))
        var wrongName = options(caPath)
        wrongName.tlsServerName = "wrong.example"
        XCTAssertThrowsError(try VaziClient.connect(wrongName))
        XCTAssertThrowsError(try VaziClient.connect(options(nil)))
        XCTAssertThrowsError(
            try VaziClient.connect(
                options(tempDir.appendingPathComponent("missing.pem").path)))
        // A server name alone must never silently mean plaintext.
        var nameOnly = options(nil)
        nameOnly.tlsServerName = "localhost"
        XCTAssertThrowsError(try VaziClient.connect(nameOnly))
        let garbage = try writePem("garbage.pem", "not a pem")
        XCTAssertThrowsError(try VaziClient.connect(options(garbage)))
    }
#else
    func testTlsFakeServerRunsOnLinuxOnly() throws {
        throw XCTSkip(
            "TLS fake-server test runs on Linux CI; the Apple "
                + "NWConnection/Security path is static-review only")
    }
#endif
}
