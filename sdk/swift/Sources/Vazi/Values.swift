// UNTESTED-NO-TOOLCHAIN: written against docs/VZP_PROTOCOL.md mirroring
// the tested Rust/TypeScript/Python SDKs; no Swift toolchain exists on
// the build machine, so this has never been compiled or run.

import Foundation

/// Typed VZP/1 value. Money/decimal carry exact decimal strings for
/// the i128 wire form (Swift has no portable Int128).
public enum VaziValue: Equatable {
    case null
    case bool(Bool)
    case int16(Int16)
    case int32(Int32)
    case int64(Int64)
    case uint64(UInt64)
    case double(Double)
    case decimal(scaled: String, scale: UInt8)
    case text(String)
    case binary([UInt8])
    case uuid([UInt8]) // 16 bytes, canonical order
    case json(String)
    case date(days: Int32) // days since 1970-01-01
    case time(micros: Int64) // microseconds since midnight
    case timestamp(micros: Int64) // microseconds since Unix epoch (UTC)
    case money(minor: String, currency: String)
    case percentage(Int64) // hundredths of a percent: 12.5% = 1250
    case email(String)
    case phone(String)
    case geo(lat: Double, lon: Double)

    public static func money(minor: Int64, currency: String) -> VaziValue {
        .money(minor: String(minor), currency: currency)
    }

    public static func uuid(_ string: String) throws -> VaziValue {
        let hex = string.replacingOccurrences(of: "-", with: "")
        guard hex.count == 32 else {
            throw VaziError(code: 1001, message: "invalid uuid: \(string)")
        }
        var bytes: [UInt8] = []
        var index = hex.startIndex
        while index < hex.endIndex {
            let next = hex.index(index, offsetBy: 2)
            guard let byte = UInt8(hex[index..<next], radix: 16) else {
                throw VaziError(code: 1001, message: "invalid uuid: \(string)")
            }
            bytes.append(byte)
            index = next
        }
        return .uuid(bytes)
    }
}

public struct VaziError: Error, CustomStringConvertible {
    public let code: UInt32
    public let message: String

    public init(code: UInt32, message: String) {
        self.code = code
        self.message = message
    }

    public var description: String {
        "[VAZI-\(code)] \(message)"
    }
}

enum Values {
    private static func lenBytes(_ bytes: [UInt8]) -> [UInt8] {
        var out: [UInt8] = []
        let length = UInt32(bytes.count)
        out.append(UInt8(length & 0xff))
        out.append(UInt8((length >> 8) & 0xff))
        out.append(UInt8((length >> 16) & 0xff))
        out.append(UInt8((length >> 24) & 0xff))
        out.append(contentsOf: bytes)
        return out
    }

    private static func intLe(_ value: UInt64, _ count: Int) -> [UInt8] {
        (0..<count).map { UInt8((value >> UInt64($0 * 8)) & 0xff) }
    }

    /// Decimal string -> 16-byte LE two's complement (i128).
    static func i128Le(_ decimal: String) throws -> [UInt8] {
        let negative = decimal.hasPrefix("-")
        var digits = String(decimal.dropFirst(negative ? 1 : 0))
            .drop(while: { $0 == "0" })
            .map { Int(String($0)) ?? -1 }
        if digits.contains(-1) {
            throw VaziError(code: 1001, message: "invalid integer: \(decimal)")
        }
        if digits.isEmpty {
            return [UInt8](repeating: 0, count: 16)
        }
        var bytes: [Int] = []
        while !digits.isEmpty {
            var quotient: [Int] = []
            var remainder = 0
            for digit in digits {
                let current = remainder * 10 + digit
                let q = current / 256
                remainder = current % 256
                if !quotient.isEmpty || q != 0 {
                    quotient.append(q)
                }
            }
            bytes.append(remainder)
            digits = quotient
            if bytes.count > 16 {
                throw VaziError(
                    code: 1001, message: "value does not fit in i128: \(decimal)")
            }
        }
        while bytes.count < 16 {
            bytes.append(0)
        }
        if negative {
            var carry = 1
            for i in 0..<16 {
                let value = (~bytes[i] & 0xff) + carry
                bytes[i] = value & 0xff
                carry = value >> 8
            }
            if bytes[15] & 0x80 == 0 {
                throw VaziError(
                    code: 1001, message: "value does not fit in i128: \(decimal)")
            }
        } else if bytes[15] & 0x80 != 0 {
            throw VaziError(
                code: 1001, message: "value does not fit in i128: \(decimal)")
        }
        return bytes.map { UInt8($0) }
    }

    /// 16-byte LE two's complement -> decimal string.
    static func i128FromLe(_ input: [UInt8]) -> String {
        var bytes = input.map { Int($0) }
        let negative = bytes[15] & 0x80 != 0
        if negative {
            var carry = 1
            for i in 0..<16 {
                let value = (~bytes[i] & 0xff) + carry
                bytes[i] = value & 0xff
                carry = value >> 8
            }
        }
        var digits = ""
        while bytes.contains(where: { $0 != 0 }) {
            var remainder = 0
            for i in stride(from: 15, through: 0, by: -1) {
                let current = remainder * 256 + bytes[i]
                bytes[i] = current / 10
                remainder = current % 10
            }
            digits = String(remainder) + digits
        }
        if digits.isEmpty {
            return "0"
        }
        return negative ? "-" + digits : digits
    }

    /// Phase-0 versioned value encoding: version byte + tag + LE body.
    static func encode(_ value: VaziValue) throws -> [UInt8] {
        var out: [UInt8] = [1]
        switch value {
        case .null:
            out.append(0)
        case .bool(let b):
            out.append(1)
            out.append(b ? 1 : 0)
        case .int16(let v):
            out.append(2)
            out.append(contentsOf: intLe(UInt64(bitPattern: Int64(v)), 2))
        case .int32(let v):
            out.append(3)
            out.append(contentsOf: intLe(UInt64(bitPattern: Int64(v)), 4))
        case .int64(let v):
            out.append(4)
            out.append(contentsOf: intLe(UInt64(bitPattern: v), 8))
        case .uint64(let v):
            out.append(5)
            out.append(contentsOf: intLe(v, 8))
        case .double(let v):
            out.append(6)
            out.append(contentsOf: intLe(v.bitPattern, 8))
        case .decimal(let scaled, let scale):
            out.append(7)
            out.append(contentsOf: try i128Le(scaled))
            out.append(scale)
        case .text(let s):
            out.append(8)
            out.append(contentsOf: lenBytes(Array(s.utf8)))
        case .binary(let b):
            out.append(9)
            out.append(contentsOf: lenBytes(b))
        case .uuid(let b):
            guard b.count == 16 else {
                throw VaziError(code: 1001, message: "uuid must be 16 bytes")
            }
            out.append(10)
            out.append(contentsOf: b)
        case .json(let s):
            out.append(11)
            out.append(contentsOf: lenBytes(Array(s.utf8)))
        case .date(let days):
            out.append(12)
            out.append(contentsOf: intLe(UInt64(bitPattern: Int64(days)), 4))
        case .time(let micros):
            out.append(13)
            out.append(contentsOf: intLe(UInt64(bitPattern: micros), 8))
        case .timestamp(let micros):
            out.append(14)
            out.append(contentsOf: intLe(UInt64(bitPattern: micros), 8))
        case .money(let minor, let currency):
            guard currency.count == 3, currency == currency.uppercased() else {
                throw VaziError(code: 1001, message: "invalid currency: \(currency)")
            }
            out.append(15)
            out.append(contentsOf: try i128Le(minor))
            out.append(contentsOf: Array(currency.utf8))
        case .percentage(let v):
            out.append(16)
            out.append(contentsOf: intLe(UInt64(bitPattern: v), 8))
        case .email(let s):
            out.append(17)
            out.append(contentsOf: lenBytes(Array(s.utf8)))
        case .phone(let s):
            out.append(18)
            out.append(contentsOf: lenBytes(Array(s.utf8)))
        case .geo(let lat, let lon):
            out.append(19)
            out.append(contentsOf: intLe(lat.bitPattern, 8))
            out.append(contentsOf: intLe(lon.bitPattern, 8))
        }
        return out
    }

    private struct Cursor {
        let buf: [UInt8]
        var pos = 0

        mutating func take(_ count: Int) throws -> [UInt8] {
            guard pos + count <= buf.count else {
                throw VaziError(code: 1012, message: "truncated value encoding")
            }
            let slice = Array(buf[pos..<(pos + count)])
            pos += count
            return slice
        }

        mutating func text() throws -> String {
            let lengthBytes = try take(4)
            let length = Int(lengthBytes[0]) | Int(lengthBytes[1]) << 8
                | Int(lengthBytes[2]) << 16 | Int(lengthBytes[3]) << 24
            return String(decoding: try take(length), as: UTF8.self)
        }

        mutating func intLe(_ count: Int) throws -> UInt64 {
            let bytes = try take(count)
            var value: UInt64 = 0
            for i in stride(from: count - 1, through: 0, by: -1) {
                value = (value << 8) | UInt64(bytes[i])
            }
            return value
        }
    }

    static func decode(_ buf: [UInt8]) throws -> VaziValue {
        var cursor = Cursor(buf: buf)
        let version = try cursor.take(1)[0]
        guard version == 1 else {
            throw VaziError(
                code: 1012,
                message: "unsupported value encoding version \(version)")
        }
        let tag = try cursor.take(1)[0]
        switch tag {
        case 0:
            return .null
        case 1:
            return .bool(try cursor.take(1)[0] != 0)
        case 2:
            return .int16(Int16(bitPattern: UInt16(try cursor.intLe(2))))
        case 3:
            return .int32(Int32(bitPattern: UInt32(try cursor.intLe(4))))
        case 4:
            return .int64(Int64(bitPattern: try cursor.intLe(8)))
        case 5:
            return .uint64(try cursor.intLe(8))
        case 6:
            return .double(Double(bitPattern: try cursor.intLe(8)))
        case 7:
            let scaled = i128FromLe(try cursor.take(16))
            let scale = try cursor.take(1)[0]
            return .decimal(scaled: scaled, scale: scale)
        case 8:
            return .text(try cursor.text())
        case 9:
            let lengthBytes = try cursor.take(4)
            let length = Int(lengthBytes[0]) | Int(lengthBytes[1]) << 8
                | Int(lengthBytes[2]) << 16 | Int(lengthBytes[3]) << 24
            return .binary(try cursor.take(length))
        case 10:
            return .uuid(try cursor.take(16))
        case 11:
            return .json(try cursor.text())
        case 12:
            return .date(days: Int32(bitPattern: UInt32(try cursor.intLe(4))))
        case 13:
            return .time(micros: Int64(bitPattern: try cursor.intLe(8)))
        case 14:
            return .timestamp(micros: Int64(bitPattern: try cursor.intLe(8)))
        case 15:
            let minor = i128FromLe(try cursor.take(16))
            let currency = String(decoding: try cursor.take(3), as: UTF8.self)
            return .money(minor: minor, currency: currency)
        case 16:
            return .percentage(Int64(bitPattern: try cursor.intLe(8)))
        case 17:
            return .email(try cursor.text())
        case 18:
            return .phone(try cursor.text())
        case 19:
            let lat = Double(bitPattern: try cursor.intLe(8))
            let lon = Double(bitPattern: try cursor.intLe(8))
            return .geo(lat: lat, lon: lon)
        default:
            throw VaziError(code: 1012, message: "unknown value tag \(tag)")
        }
    }
}
