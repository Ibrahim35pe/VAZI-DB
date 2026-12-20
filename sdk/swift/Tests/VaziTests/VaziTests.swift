// UNTESTED-NO-TOOLCHAIN: written, never run (no Swift toolchain here).

import XCTest
@testable import Vazi

final class VaziTests: XCTestCase {
    func testValueRoundTrip() throws {
        let cases: [VaziValue] = [
            .null,
            .bool(true),
            .int16(-5),
            .int32(42),
            .int64(-9007199254740993),
            .uint64(UInt64.max),
            .double(3.25),
            .decimal(scaled: "12345", scale: 2),
            .text("مرحبا"),
            .binary([1, 2, 3]),
            .json("{\"a\":1}"),
            .date(days: 20806),
            .time(micros: 3723000000),
            .timestamp(micros: 1700000000000000),
            .money(minor: -1050, currency: "USD"),
            .percentage(1250),
            .email("a@b.example"),
            .phone("+201000000000"),
            .geo(lat: 30.04, lon: 31.24),
            try VaziValue.uuid("550e8400-e29b-41d4-a716-446655440000"),
            // i128 beyond Int64, via decimal string: -(2^100)
            .money(minor: "-1267650600228229401496703205376", currency: "EGP"),
        ]
        for value in cases {
            XCTAssertEqual(try Values.decode(try Values.encode(value)), value)
        }
    }

    func testFrameHeader() {
        let frame = VaziClient.encodeFrame(9, [UInt8](repeating: 0, count: 8))
        XCTAssertEqual(Array(frame[0..<4]), Array("EVP1".utf8))
        XCTAssertEqual(frame[5], 9)
    }

    /// Live conformance: VAZI_TEST_PORT + VAZI_PASSWORD with a server up.
    func testLiveConformance() throws {
        let env = ProcessInfo.processInfo.environment
        guard let portString = env["VAZI_TEST_PORT"],
              let port = Int(portString) else {
            throw XCTSkip("VAZI_TEST_PORT not set")
        }
        var options = ConnectOptions()
        options.port = port
        options.username = "admin"
        options.password = env["VAZI_PASSWORD"]
        let client = try VaziClient.connect(options)
        defer { client.close() }
        _ = try client.query(
            "CREATE TABLE IF NOT EXISTS swift_items "
                + "(id BIGINT PRIMARY KEY, price MONEY(USD), note TEXT)")
        _ = try client.query("DELETE FROM swift_items")
        let stmt = try client.prepare(
            "INSERT INTO swift_items VALUES (?, ?, ?)")
        _ = try stmt.execute([.int64(1), .money(minor: 1050, currency: "USD"), .null])
        try stmt.close()
        let res = try client.query(
            "SELECT price, note FROM swift_items WHERE id = ?", [.int64(1)])
        XCTAssertEqual(res.rows.count, 1)
        XCTAssertEqual(res.rows[0][0], .money(minor: 1050, currency: "USD"))
        XCTAssertEqual(res.rows[0][1], .null)
        try client.ping()
    }
}
