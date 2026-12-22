// UNTESTED-NO-TOOLCHAIN: see Values.swift / README.md.

import Foundation
#if canImport(Glibc)
import Glibc
#elseif canImport(Darwin)
import Darwin
#endif

public struct ConnectOptions {
    public var host: String = "127.0.0.1"
    public var port: Int = 7654
    public var database: String? = nil
    public var username: String? = nil
    public var password: String? = nil
    public var schemaRevision: UInt64? = nil
    public var clientName: String = "vazi-swift"
    public var clientVersion: String = "3.0.0"
    public var allowRetired: Bool = false
    public var maxFrame: Int = 160 * 1024 * 1024
    public var timeoutSeconds: Int = 10
    /// CA bundle PEM path; when set, enables TLS (VZP over TLS)
    /// verified against that bundle. For the server's generated
    /// self-signed dev certificate, pass its cert.pem (pinning).
    /// Nil = plain TCP (default). There is no insecure /
    /// skip-verify option.
    public var tlsCaPath: String? = nil
    /// Name verified against the certificate (and sent as SNI);
    /// nil = host.
    public var tlsServerName: String? = nil

    public init() {}
}

public struct QueryResult {
    public let columns: [String]
    public let rows: [[VaziValue]]
    public let rowsAffected: UInt64
    public let message: String
    public let pinnedRevision: UInt64?
}

public enum Isolation: UInt8 {
    case `default` = 0
    case readCommitted = 1
    case repeatableRead = 2
    case serializable = 3
}

/// VZP/1 client: one connection = one pinned session (revision +
/// lease + transaction). Requests are serialised. Plain TCP by
/// default; TLS with certificate verification via
/// `ConnectOptions.tlsCaPath` (see Tls.swift). No third-party
/// dependencies (OpenSSL system library on Linux, Network +
/// Security on Apple platforms).
public final class VaziClient {
    private static let protocolVersion: UInt8 = 1
    private static let hello: UInt8 = 1
    private static let auth: UInt8 = 2
    private static let queryMsg: UInt8 = 3
    private static let prepareMsg: UInt8 = 4
    private static let executeMsg: UInt8 = 5
    private static let beginMsg: UInt8 = 6
    private static let commitMsg: UInt8 = 7
    private static let rollbackMsg: UInt8 = 8
    private static let pingMsg: UInt8 = 9
    private static let byeMsg: UInt8 = 10
    private static let closePreparedMsg: UInt8 = 11
    private static let helloOk: UInt8 = 101
    private static let authOk: UInt8 = 102
    private static let resultBegin: UInt8 = 103
    private static let rowBatch: UInt8 = 104
    private static let resultEnd: UInt8 = 105
    private static let preparedMsg: UInt8 = 106
    private static let okMsg: UInt8 = 107
    private static let pongMsg: UInt8 = 108
    private static let errorMsg: UInt8 = 109

    private var fd: Int32
    private var tls: TlsTransport?
    private var maxFrame: Int
    private var closed = false
    private let lock = NSLock()

    public private(set) var database: String?
    public private(set) var serverName: String?
    public private(set) var serverVersion: String?
    public private(set) var negotiatedVersion: Int = 0
    public private(set) var activeRevision: UInt64?
    public private(set) var username: String?
    public private(set) var role: String?
    public private(set) var pinnedRevision: UInt64?
    public private(set) var leaseId: UInt64?
    public private(set) var inTransaction: Bool = false

    private init(fd: Int32, maxFrame: Int, tls: TlsTransport? = nil) {
        self.fd = fd
        self.maxFrame = maxFrame
        self.tls = tls
    }

    // -- payload writer/reader (big-endian primitives) ------------------
    private struct Writer {
        var buf: [UInt8] = []

        mutating func u8(_ value: UInt8) { buf.append(value) }
        mutating func bool(_ value: Bool) { u8(value ? 1 : 0) }
        mutating func u16(_ value: UInt16) {
            buf.append(UInt8(value >> 8))
            buf.append(UInt8(value & 0xff))
        }
        mutating func u32(_ value: UInt32) {
            for shift in [24, 16, 8, 0] {
                buf.append(UInt8((value >> UInt32(shift)) & 0xff))
            }
        }
        mutating func u64(_ value: UInt64) {
            for shift in stride(from: 56, through: 0, by: -8) {
                buf.append(UInt8((value >> UInt64(shift)) & 0xff))
            }
        }
        mutating func bytes(_ bytes: [UInt8]) {
            u32(UInt32(bytes.count))
            buf.append(contentsOf: bytes)
        }
        mutating func string(_ value: String) { bytes(Array(value.utf8)) }
        mutating func optU64(_ value: UInt64?) {
            guard let value else {
                bool(false)
                return
            }
            bool(true)
            u64(value)
        }
        mutating func values(_ values: [VaziValue]) throws {
            u32(UInt32(values.count))
            for value in values {
                bytes(try Values.encode(value))
            }
        }
    }

    private struct Reader {
        let buf: [UInt8]
        var pos = 0

        mutating func take(_ count: Int) throws -> [UInt8] {
            guard pos + count <= buf.count else {
                throw VaziError(code: 1012, message: "truncated message payload")
            }
            let slice = Array(buf[pos..<(pos + count)])
            pos += count
            return slice
        }

        mutating func u8() throws -> UInt8 { try take(1)[0] }

        mutating func bool() throws -> Bool {
            let value = try u8()
            guard value <= 1 else {
                throw VaziError(code: 1012, message: "invalid bool byte \(value)")
            }
            return value == 1
        }

        mutating func u16() throws -> UInt16 {
            let bytes = try take(2)
            return UInt16(bytes[0]) << 8 | UInt16(bytes[1])
        }

        mutating func u32() throws -> UInt32 {
            let bytes = try take(4)
            return UInt32(bytes[0]) << 24 | UInt32(bytes[1]) << 16
                | UInt32(bytes[2]) << 8 | UInt32(bytes[3])
        }

        mutating func u64() throws -> UInt64 {
            let bytes = try take(8)
            var value: UInt64 = 0
            for byte in bytes {
                value = (value << 8) | UInt64(byte)
            }
            return value
        }

        mutating func bytes() throws -> [UInt8] { try take(Int(try u32())) }
        mutating func string() throws -> String {
            String(decoding: try bytes(), as: UTF8.self)
        }
        mutating func optU64() throws -> UInt64? {
            try bool() ? try u64() : nil
        }

        mutating func values() throws -> [VaziValue] {
            let count = try u32()
            var values: [VaziValue] = []
            for _ in 0..<count {
                values.append(try Values.decode(try bytes()))
            }
            return values
        }

        func finish() throws {
            guard pos == buf.count else {
                throw VaziError(
                    code: 1012, message: "trailing bytes in message payload")
            }
        }
    }

    // CRC-32 (IEEE), table-driven — same checksum as the Rust core.
    private static let crcTable: [UInt32] = (0..<256).map { i in
        var c = UInt32(i)
        for _ in 0..<8 {
            c = (c & 1) != 0 ? 0xedb88320 ^ (c >> 1) : c >> 1
        }
        return c
    }

    static func crc32(_ data: [UInt8]) -> UInt32 {
        var crc: UInt32 = 0xffffffff
        for byte in data {
            crc = crcTable[Int((crc ^ UInt32(byte)) & 0xff)] ^ (crc >> 8)
        }
        return crc ^ 0xffffffff
    }

    static func encodeFrame(_ msgType: UInt8, _ payload: [UInt8]) -> [UInt8] {
        var frame: [UInt8] = Array("EVP1".utf8)
        frame.append(protocolVersion)
        frame.append(msgType)
        frame.append(0)
        frame.append(0)
        let length = UInt32(payload.count)
        for shift in [24, 16, 8, 0] {
            frame.append(UInt8((length >> UInt32(shift)) & 0xff))
        }
        frame.append(contentsOf: payload)
        let crc = crc32(frame)
        for shift in [24, 16, 8, 0] {
            frame.append(UInt8((crc >> UInt32(shift)) & 0xff))
        }
        return frame
    }

    private static func roleName(_ code: UInt8) -> String? {
        switch code {
        case 1: return "admin"
        case 2: return "readwrite"
        case 3: return "readonly"
        default: return nil
        }
    }

    private static func openSocket(host: String, port: Int, timeoutSeconds: Int) throws -> Int32 {
        var hints = addrinfo()
        hints.ai_family = AF_UNSPEC
        #if os(Linux)
        hints.ai_socktype = Int32(SOCK_STREAM.rawValue)
        #else
        hints.ai_socktype = SOCK_STREAM
        #endif
        var result: UnsafeMutablePointer<addrinfo>?
        let status = getaddrinfo(host, String(port), &hints, &result)
        guard status == 0, let first = result else {
            throw VaziError(
                code: 1012, message: "cannot resolve \(host):\(port)")
        }
        defer { freeaddrinfo(result) }
        var pointer: UnsafeMutablePointer<addrinfo>? = first
        while let info = pointer {
            let fd = socket(
                info.pointee.ai_family, info.pointee.ai_socktype,
                info.pointee.ai_protocol)
            if fd >= 0 {
                var timeout = timeval(tv_sec: timeoutSeconds, tv_usec: 0)
                setsockopt(
                    fd, SOL_SOCKET, SO_RCVTIMEO, &timeout,
                    socklen_t(MemoryLayout<timeval>.size))
                setsockopt(
                    fd, SOL_SOCKET, SO_SNDTIMEO, &timeout,
                    socklen_t(MemoryLayout<timeval>.size))
                if Self.posixConnect(fd, info.pointee.ai_addr, info.pointee.ai_addrlen) == 0 {
                    return fd
                }
                Self.posixClose(fd)
            }
            pointer = info.pointee.ai_next
        }
        throw VaziError(code: 1012, message: "cannot connect to \(host):\(port)")
    }

    public static func connect(_ options: ConnectOptions) throws -> VaziClient {
        if options.tlsCaPath == nil,
           let name = options.tlsServerName, !name.isEmpty {
            // A server name alone must never silently mean plaintext.
            throw VaziError(
                code: 1012,
                message: "tlsServerName is set but tlsCaPath is not: "
                    + "TLS needs a CA bundle (plain TCP is the default)")
        }
        let client: VaziClient
        if let caPath = options.tlsCaPath {
            let tls = try TlsTransport.connect(
                host: options.host, port: options.port,
                timeoutSeconds: options.timeoutSeconds,
                caPath: caPath,
                serverName: (options.tlsServerName?.isEmpty == false)
                    ? options.tlsServerName! : options.host,
                openPlainSocket: {
                    try openSocket(
                        host: options.host, port: options.port,
                        timeoutSeconds: options.timeoutSeconds)
                })
            client = VaziClient(fd: -1, maxFrame: options.maxFrame, tls: tls)
        } else {
            let fd = try openSocket(
                host: options.host, port: options.port,
                timeoutSeconds: options.timeoutSeconds)
            client = VaziClient(fd: fd, maxFrame: options.maxFrame)
        }
        do {
            var hello = Writer()
            hello.u16(1)
            hello.u16(1)
            hello.string(options.database ?? "")
            hello.optU64(options.schemaRevision)
            hello.string(options.clientName)
            hello.string(options.clientVersion)
            hello.bool(options.allowRetired)
            var reader = Reader(buf: try client.request(helloMsgType, hello.buf, helloOk))
            client.negotiatedVersion = Int(try reader.u16())
            client.serverName = try reader.string()
            client.serverVersion = try reader.string()
            client.database = try reader.string()
            client.activeRevision = try reader.optU64()
            let authRequired = try reader.bool()
            client.maxFrame = min(client.maxFrame, Int(try reader.u32()))
            let pinned = try reader.optU64()
            let lease = try reader.optU64()
            let roleCode = try reader.u8()
            try reader.finish()
            if authRequired {
                guard let username = options.username else {
                    throw VaziError(
                        code: 1010,
                        message: "server requires AUTH but no username was given")
                }
                var auth = Writer()
                auth.string(username)
                auth.string(options.password ?? "")
                var authReader = Reader(buf: try client.request(Self.auth, auth.buf, authOk))
                client.username = try authReader.string()
                client.role = roleName(try authReader.u8())
                client.pinnedRevision = try authReader.optU64()
                client.leaseId = try authReader.optU64()
                try authReader.finish()
            } else {
                client.username = "anonymous"
                client.role = roleName(roleCode)
                client.pinnedRevision = pinned
                client.leaseId = lease
            }
            return client
        } catch {
            if let tls = client.tls {
                tls.close()
            } else {
                Self.posixClose(client.fd)
            }
            throw error
        }
    }

    // `hello`/`auth` are also local names above; alias the constants.
    private static var helloMsgType: UInt8 { hello }

    private func readExact(_ count: Int) throws -> [UInt8] {
        if let tls {
            return try tls.readExact(count)
        }
        var buffer = [UInt8](repeating: 0, count: count)
        var offset = 0
        while offset < count {
            let read = buffer.withUnsafeMutableBufferPointer { pointer in
                recv(fd, pointer.baseAddress! + offset, count - offset, 0)
            }
            if read <= 0 {
                throw VaziError(code: 1012, message: "connection closed by server")
            }
            offset += read
        }
        return buffer
    }

    private func readFrame() throws -> (type: UInt8, payload: [UInt8]) {
        let header = try readExact(12)
        guard Array(header[0..<4]) == Array("EVP1".utf8) else {
            throw VaziError(code: 1012, message: "bad frame magic (not VZP/1)")
        }
        guard header[4] == Self.protocolVersion else {
            throw VaziError(
                code: 1004,
                message: "unsupported VZP frame version \(header[4])")
        }
        let length = Int(header[8]) << 24 | Int(header[9]) << 16
            | Int(header[10]) << 8 | Int(header[11])
        guard length <= maxFrame else {
            throw VaziError(
                code: 1012,
                message: "frame payload \(length) exceeds max_frame \(maxFrame)")
        }
        let payload = try readExact(length)
        let crcBytes = try readExact(4)
        let expected = UInt32(crcBytes[0]) << 24 | UInt32(crcBytes[1]) << 16
            | UInt32(crcBytes[2]) << 8 | UInt32(crcBytes[3])
        guard Self.crc32(header + payload) == expected else {
            throw VaziError(code: 1012, message: "frame CRC32 mismatch")
        }
        return (header[5], payload)
    }

    private static func decodeError(_ payload: [UInt8]) throws -> VaziError {
        var reader = Reader(buf: payload)
        return VaziError(code: try reader.u32(), message: try reader.string())
    }

    private func expect(_ type: UInt8) throws -> [UInt8] {
        let frame = try readFrame()
        if frame.type == Self.errorMsg {
            throw try Self.decodeError(frame.payload)
        }
        guard frame.type == type else {
            throw VaziError(
                code: 1012, message: "unexpected message type \(frame.type)")
        }
        return frame.payload
    }

    private func send(_ msgType: UInt8, _ payload: [UInt8]) throws {
        guard !closed else {
            throw VaziError(code: 1012, message: "client is closed")
        }
        let frame = Self.encodeFrame(msgType, payload)
        if let tls {
            try tls.writeAll(frame)
            return
        }
        var offset = 0
        while offset < frame.count {
            let written = frame.withUnsafeBufferPointer { pointer in
                // MSG_NOSIGNAL is Linux-only, so use 0 and rely on the
                // host app's SIGPIPE handling.
                Self.rawSend(fd, pointer.baseAddress! + offset, frame.count - offset)
            }
            if written <= 0 {
                throw VaziError(code: 1012, message: "failed to write to server")
            }
            offset += written
        }
    }

    private func request(
        _ msgType: UInt8, _ payload: [UInt8], _ expected: UInt8
    ) throws -> [UInt8] {
        try send(msgType, payload)
        return try expect(expected)
    }

    private func readResult() throws -> QueryResult {
        var reader = Reader(buf: try expect(Self.resultBegin))
        let columnCount = try reader.u32()
        var columns: [String] = []
        for _ in 0..<columnCount {
            columns.append(try reader.string())
        }
        try reader.finish()
        var rows: [[VaziValue]] = []
        while true {
            let frame = try readFrame()
            if frame.type == Self.errorMsg {
                throw try Self.decodeError(frame.payload)
            }
            var frameReader = Reader(buf: frame.payload)
            if frame.type == Self.rowBatch {
                let count = try frameReader.u32()
                for _ in 0..<count {
                    rows.append(try frameReader.values())
                }
                try frameReader.finish()
            } else if frame.type == Self.resultEnd {
                let rowsAffected = try frameReader.u64()
                let message = try frameReader.string()
                let totalRows = try frameReader.u64()
                let pinned = try frameReader.optU64()
                try frameReader.finish()
                guard totalRows == UInt64(rows.count) else {
                    throw VaziError(
                        code: 1012,
                        message: "result row count mismatch: streamed "
                            + "\(rows.count), RESULT_END says \(totalRows)")
                }
                if let pinned {
                    pinnedRevision = pinned
                }
                return QueryResult(
                    columns: columns, rows: rows, rowsAffected: rowsAffected,
                    message: message, pinnedRevision: pinned)
            } else {
                throw VaziError(
                    code: 1012,
                    message: "unexpected message type \(frame.type) in result stream")
            }
        }
    }

    private func ok(_ msgType: UInt8, _ payload: [UInt8]) throws {
        var reader = Reader(buf: try request(msgType, payload, Self.okMsg))
        _ = try reader.string()
        _ = try reader.u64()
        let pinned = try reader.optU64()
        inTransaction = try reader.bool()
        try reader.finish()
        if let pinned {
            pinnedRevision = pinned
        }
    }

    /// Run SQL with typed parameters (? / $1 placeholders).
    public func query(
        _ sql: String, _ params: [VaziValue] = []
    ) throws -> QueryResult {
        lock.lock()
        defer { lock.unlock() }
        var writer = Writer()
        writer.string(sql)
        try writer.values(params)
        try send(Self.queryMsg, writer.buf)
        return try readResult()
    }

    public final class PreparedStatement {
        private let client: VaziClient
        public let id: UInt64
        public let paramCount: UInt32
        public let sql: String

        init(client: VaziClient, id: UInt64, paramCount: UInt32, sql: String) {
            self.client = client
            self.id = id
            self.paramCount = paramCount
            self.sql = sql
        }

        public func execute(
            _ params: [VaziValue] = []
        ) throws -> QueryResult {
            client.lock.lock()
            defer { client.lock.unlock() }
            var writer = Writer()
            writer.u64(id)
            try writer.values(params)
            try client.send(VaziClient.executeMsg, writer.buf)
            return try client.readResult()
        }

        public func close() throws {
            client.lock.lock()
            defer { client.lock.unlock() }
            var writer = Writer()
            writer.u64(id)
            try client.ok(VaziClient.closePreparedMsg, writer.buf)
        }
    }

    public func prepare(_ sql: String) throws -> PreparedStatement {
        lock.lock()
        defer { lock.unlock() }
        var writer = Writer()
        writer.string(sql)
        var reader = Reader(
            buf: try request(Self.prepareMsg, writer.buf, Self.preparedMsg))
        let id = try reader.u64()
        let count = try reader.u32()
        try reader.finish()
        return PreparedStatement(
            client: self, id: id, paramCount: count, sql: sql)
    }

    public func begin(_ isolation: Isolation = .default) throws {
        lock.lock()
        defer { lock.unlock() }
        try ok(Self.beginMsg, [isolation.rawValue])
    }

    public func commit() throws {
        lock.lock()
        defer { lock.unlock() }
        try ok(Self.commitMsg, [])
    }

    public func rollback() throws {
        lock.lock()
        defer { lock.unlock() }
        try ok(Self.rollbackMsg, [])
    }

    /// Run body in a transaction: commit on success, rollback on error.
    public func transaction<T>(
        _ isolation: Isolation = .default,
        _ body: (VaziClient) throws -> T
    ) throws -> T {
        try begin(isolation)
        let result: T
        do {
            result = try body(self)
        } catch {
            try? rollback()
            throw error
        }
        try commit()
        return result
    }

    /// Heartbeat: renews the session lease server-side.
    public func ping() throws {
        let nonce = UInt64(Date().timeIntervalSince1970 * 1_000_000)
        lock.lock()
        defer { lock.unlock() }
        var writer = Writer()
        writer.u64(nonce)
        var reader = Reader(
            buf: try request(Self.pingMsg, writer.buf, Self.pongMsg))
        let echoed = try reader.u64()
        let pinned = try reader.optU64()
        let lease = try reader.optU64()
        try reader.finish()
        guard echoed == nonce else {
            throw VaziError(code: 1012, message: "PONG nonce mismatch")
        }
        if let pinned {
            pinnedRevision = pinned
        }
        if let lease {
            leaseId = lease
        }
    }

    public func close() {
        lock.lock()
        defer { lock.unlock() }
        guard !closed else { return }
        closed = true
        let frame = Self.encodeFrame(Self.byeMsg, [])
        if let tls {
            try? tls.writeAll(frame)
        } else {
            _ = frame.withUnsafeBufferPointer { pointer in
                Self.rawSend(fd, pointer.baseAddress!, frame.count)
            }
        }
        _ = try? readFrame()
        if let tls {
            tls.close()
        } else {
            Self.posixClose(fd)
        }
    }

    private static func rawSend(
        _ fd: Int32, _ buffer: UnsafeRawPointer, _ count: Int
    ) -> Int {
        #if canImport(Glibc)
        return Glibc.send(fd, buffer, count, 0)
        #elseif canImport(Darwin)
        return Darwin.send(fd, buffer, count, 0)
        #else
        return -1
        #endif
    }

    // `connect`/`close` are shadowed by this class's own members, so
    // the POSIX calls must be module-qualified.
    private static func posixConnect(
        _ fd: Int32, _ addr: UnsafePointer<sockaddr>?, _ len: socklen_t
    ) -> Int32 {
        #if canImport(Glibc)
        return Glibc.connect(fd, addr, len)
        #elseif canImport(Darwin)
        return Darwin.connect(fd, addr, len)
        #else
        return -1
        #endif
    }

    private static func posixClose(_ fd: Int32) {
        #if canImport(Glibc)
        Glibc.close(fd)
        #elseif canImport(Darwin)
        Darwin.close(fd)
        #endif
    }
}
