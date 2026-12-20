// UNTESTED-NO-TOOLCHAIN example. Start a server first, then:
//   VAZI_PASSWORD=<redacted>
// Run inside a package that depends on ../ (see README).

import Vazi
import Foundation

var options = ConnectOptions()
options.port = Int(ProcessInfo.processInfo.environment["VAZI_PORT"] ?? "") ?? 7654
options.username = "admin"
options.password = ProcessInfo.processInfo.environment["VAZI_PASSWORD"]
let client = try VaziClient.connect(options)
defer { client.close() }
print(
    "connected database=\(client.database ?? "-") "
        + "revision=\(String(describing: client.pinnedRevision)) "
        + "role=\(client.role ?? "-")")
_ = try client.query(
    "CREATE TABLE IF NOT EXISTS users "
        + "(id BIGINT PRIMARY KEY, name TEXT, balance MONEY(USD))")
_ = try client.transaction { tx in
    try tx.query(
        "INSERT INTO users VALUES (?, ?, ?)",
        [.int64(1), .text("Ibrahim"), .money(minor: 1050, currency: "USD")])
}
let res = try client.query("SELECT id, name, balance FROM users ORDER BY id")
for row in res.rows {
    print(row)
}
try client.ping()
