// TLS transport for the Swift SDK (VZP over TLS).
//
// Verification is always on: the server certificate must chain to
// a CA in the operator-supplied PEM bundle (`tlsCaPath`) and match
// the server name (`tlsServerName`, default host). For the server's
// generated self-signed dev certificate, pass that exact cert.pem
// as the CA bundle (pinning). There is deliberately no
// insecure/skip-verify option. Plain TCP remains the default when
// `tlsCaPath` is nil (see VaziClient.connect).
//
// Platform stacks (no third-party dependencies):
// - Linux: OpenSSL via the CVaziOpenSSL system-library target
//   (build-time libssl-dev; linked only on Linux).
// - Apple: Network framework (NWConnection) with a Security
//   verify block anchoring trust to the supplied bundle only.

import Foundation
#if os(Linux)
import Glibc
import CVaziOpenSSL
#elseif canImport(Darwin)
import Darwin
#endif
#if canImport(Network) && canImport(Security)
import Network
import Security
#endif

/// Read + sanity-check the CA bundle PEM, with the same errors the
/// other SDKs raise.
private func readCaBundle(_ caPath: String) throws -> String {
    let pem: String
    do {
        pem = try String(contentsOfFile: caPath, encoding: .utf8)
    } catch {
        throw VaziError(
            code: 1012, message: "cannot read TLS CA bundle \(caPath): \(error)")
    }
    guard pem.contains("-----BEGIN CERTIFICATE-----") else {
        throw VaziError(
            code: 1012, message: "no CERTIFICATE block in TLS CA bundle \(caPath)")
    }
    return pem
}

#if os(Linux)

final class TlsTransport {
    private var context: OpaquePointer?
    private var ssl: OpaquePointer?
    private let fd: Int32
    private var closed = false

    private init(fd: Int32, context: OpaquePointer, ssl: OpaquePointer) {
        self.fd = fd
        self.context = context
        self.ssl = ssl
    }

    static func connect(
        host: String, port: Int, timeoutSeconds: Int,
        caPath: String, serverName: String,
        openPlainSocket: () throws -> Int32
    ) throws -> TlsTransport {
        _ = try readCaBundle(caPath)
        let fd = try openPlainSocket()
        guard let context = SSL_CTX_new(TLS_client_method()) else {
            Glibc.close(fd)
            throw VaziError(code: 1012, message: "TLS setup failed")
        }
        func fail(_ message: String) -> VaziError {
            SSL_CTX_free(context)
            Glibc.close(fd)
            return VaziError(code: 1012, message: message)
        }
        guard vazi_ssl_ctx_set_min_tls12(context) == 1 else {
            throw fail("TLS setup failed")
        }
        guard SSL_CTX_load_verify_locations(context, caPath, nil) == 1 else {
            throw fail("cannot read TLS CA bundle \(caPath)")
        }
        SSL_CTX_set_verify(
            context,
            SSL_VERIFY_PEER | SSL_VERIFY_FAIL_IF_NO_PEER_CERT, nil)
        guard let ssl = SSL_new(context) else {
            throw fail("TLS setup failed")
        }
        guard SSL_set_fd(ssl, fd) == 1,
              vazi_ssl_set_host(ssl, serverName) == 1,
              vazi_ssl_set_sni(ssl, serverName) == 1 else {
            // Hostname verification must never be silently off.
            SSL_free(ssl)
            throw fail("TLS setup failed for \(serverName)")
        }
        // The socket already carries SO_RCVTIMEO/SO_SNDTIMEO, which
        // bounds the handshake. X509_V_OK == 0.
        guard SSL_connect(ssl) == 1, SSL_get_verify_result(ssl) == 0 else {
            SSL_free(ssl)
            throw fail(
                "TLS handshake/verification failed for \(serverName)")
        }
        return TlsTransport(fd: fd, context: context, ssl: ssl)
    }

    func readExact(_ count: Int) throws -> [UInt8] {
        guard let ssl else {
            throw VaziError(code: 1012, message: "connection closed by server")
        }
        var buffer = [UInt8](repeating: 0, count: count)
        var offset = 0
        while offset < count {
            let read = buffer.withUnsafeMutableBufferPointer { pointer in
                SSL_read(
                    ssl, pointer.baseAddress! + offset,
                    Int32(count - offset))
            }
            guard read > 0 else {
                throw VaziError(
                    code: 1012, message: "connection closed by server")
            }
            offset += Int(read)
        }
        return buffer
    }

    func writeAll(_ bytes: [UInt8]) throws {
        guard let ssl else {
            throw VaziError(code: 1012, message: "client is closed")
        }
        var offset = 0
        while offset < bytes.count {
            let written = bytes.withUnsafeBufferPointer { pointer in
                SSL_write(
                    ssl, pointer.baseAddress! + offset,
                    Int32(bytes.count - offset))
            }
            guard written > 0 else {
                throw VaziError(
                    code: 1012, message: "failed to write to server")
            }
            offset += Int(written)
        }
    }

    func close() {
        guard !closed else { return }
        closed = true
        if let ssl {
            _ = SSL_shutdown(ssl)
            SSL_free(ssl)
            self.ssl = nil
        }
        if let context {
            SSL_CTX_free(context)
            self.context = nil
        }
        Glibc.close(fd)
    }
}

#elseif canImport(Network) && canImport(Security)

final class TlsTransport {
    private let connection: NWConnection
    private let queue = DispatchQueue(label: "io.vazi.tls")
    private let timeoutSeconds: Int
    private var buffer: [UInt8] = []
    private var closed = false

    private init(connection: NWConnection, timeoutSeconds: Int) {
        self.connection = connection
        self.timeoutSeconds = timeoutSeconds
    }

    /// Parse every CERTIFICATE block in the PEM bundle into trust
    /// anchors (the pinned self-signed cert is its own anchor).
    private static func anchors(fromPem pem: String) -> [SecCertificate] {
        var anchors: [SecCertificate] = []
        var rest = pem[...]
        while let start = rest.range(of: "-----BEGIN CERTIFICATE-----"),
              let end = rest.range(
                of: "-----END CERTIFICATE-----",
                range: start.upperBound..<rest.endIndex) {
            let base64 = rest[start.upperBound..<end.lowerBound]
                .filter { !$0.isWhitespace }
            if let der = Data(base64Encoded: String(base64)),
               let certificate = SecCertificateCreateWithData(
                nil, der as CFData) {
                anchors.append(certificate)
            }
            rest = rest[end.upperBound...]
        }
        return anchors
    }

    static func connect(
        host: String, port: Int, timeoutSeconds: Int,
        caPath: String, serverName: String,
        openPlainSocket: () throws -> Int32
    ) throws -> TlsTransport {
        // NWConnection dials itself; the plain socket is Linux-only.
        _ = openPlainSocket
        let pem = try readCaBundle(caPath)
        let anchors = anchors(fromPem: pem)
        guard !anchors.isEmpty else {
            throw VaziError(
                code: 1012,
                message: "no CERTIFICATE block in TLS CA bundle \(caPath)")
        }
        guard let nwPort = NWEndpoint.Port(rawValue: UInt16(port)) else {
            throw VaziError(code: 1012, message: "invalid port \(port)")
        }
        let tlsOptions = NWProtocolTLS.Options()
        let securityOptions = tlsOptions.securityProtocolOptions
        sec_protocol_options_set_min_tls_protocol_version(
            securityOptions, .TLSv12)
        if serverName != host {
            sec_protocol_options_set_tls_server_name(
                securityOptions, serverName)
        }
        // Trust only the supplied bundle, and verify the server
        // name with the SSL policy. No insecure fallback.
        sec_protocol_options_set_verify_block(
            securityOptions,
            { _, trust, complete in
                let secTrust = sec_trust_copy_ref(trust)
                    .takeRetainedValue()
                SecTrustSetAnchorCertificates(
                    secTrust, anchors as CFArray)
                SecTrustSetAnchorCertificatesOnly(secTrust, true)
                let policy = SecPolicyCreateSSL(
                    true, serverName as CFString)
                SecTrustSetPolicies(secTrust, policy)
                var error: CFError?
                complete(
                    SecTrustEvaluateWithError(secTrust, &error))
            },
            DispatchQueue(label: "io.vazi.tls.verify"))
        let parameters = NWParameters(
            tls: tlsOptions, tcp: NWProtocolTCP.Options())
        let connection = NWConnection(
            host: NWEndpoint.Host(host), port: nwPort, using: parameters)
        let transport = TlsTransport(
            connection: connection, timeoutSeconds: timeoutSeconds)
        let ready = DispatchSemaphore(value: 0)
        var failure: NWError?
        connection.stateUpdateHandler = { state in
            switch state {
            case .ready:
                ready.signal()
            case .failed(let error):
                failure = error
                ready.signal()
            case .cancelled:
                ready.signal()
            default:
                break
            }
        }
        connection.start(queue: transport.queue)
        if ready.wait(
            timeout: .now() + .seconds(timeoutSeconds)) == .timedOut {
            connection.cancel()
            throw VaziError(
                code: 1012,
                message: "TLS handshake with \(serverName) timed out")
        }
        if let failure {
            connection.cancel()
            throw VaziError(
                code: 1012,
                message: "TLS handshake/verification failed for "
                    + "\(serverName): \(failure)")
        }
        return transport
    }

    func readExact(_ count: Int) throws -> [UInt8] {
        while buffer.count < count {
            let done = DispatchSemaphore(value: 0)
            var received: Data?
            var receiveError: NWError?
            var isComplete = false
            connection.receive(
                minimumIncompleteLength: 1, maximumLength: 1 << 16
            ) { data, _, complete, error in
                received = data
                isComplete = complete
                receiveError = error
                done.signal()
            }
            if done.wait(
                timeout: .now() + .seconds(timeoutSeconds)) == .timedOut {
                throw VaziError(
                    code: 1012, message: "connection closed by server")
            }
            if receiveError != nil || (received == nil && isComplete)
                || (received?.isEmpty == true && isComplete) {
                throw VaziError(
                    code: 1012, message: "connection closed by server")
            }
            if let received {
                buffer.append(contentsOf: received)
            }
        }
        let slice = Array(buffer[0..<count])
        buffer.removeFirst(count)
        return slice
    }

    func writeAll(_ bytes: [UInt8]) throws {
        let done = DispatchSemaphore(value: 0)
        var sendError: NWError?
        connection.send(
            content: Data(bytes),
            completion: .contentProcessed { error in
                sendError = error
                done.signal()
            })
        if done.wait(
            timeout: .now() + .seconds(timeoutSeconds)) == .timedOut
            || sendError != nil {
            throw VaziError(
                code: 1012, message: "failed to write to server")
        }
    }

    func close() {
        guard !closed else { return }
        closed = true
        connection.cancel()
    }
}

#else

final class TlsTransport {
    private init() {}

    static func connect(
        host: String, port: Int, timeoutSeconds: Int,
        caPath: String, serverName: String,
        openPlainSocket: () throws -> Int32
    ) throws -> TlsTransport {
        throw VaziError(
            code: 1012,
            message: "TLS is not available on this platform")
    }

    func readExact(_ count: Int) throws -> [UInt8] {
        throw VaziError(code: 1012, message: "connection closed by server")
    }

    func writeAll(_ bytes: [UInt8]) throws {
        throw VaziError(code: 1012, message: "client is closed")
    }

    func close() {}
}

#endif
