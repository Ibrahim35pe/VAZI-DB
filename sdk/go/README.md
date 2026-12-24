> **Version 3 module path:** the v3 line is published from `sdk/go/v3`
> (`github.com/Ibrahim35pe/VAZI-DB/sdk/go/v3`); this directory is the pre-v3
> module and is kept unchanged.

# Vazi DB Go SDK — UNTESTED-NO-TOOLCHAIN

> **Status: UNTESTED-NO-TOOLCHAIN.** This is source-complete VZP/1
> client code mirroring the tested Rust/TypeScript/Python SDKs
> (framing + CRC-32, HELLO/AUTH, typed query params/results incl.
> money/decimal/uuid/null, prepared statements, transactions, ping,
> coded errors), but **no Go toolchain exists on the build machine**,
> so it has never been compiled or run. Treat it as unproven until
> `go test ./...` passes, including the live test against a real
> server. Syntax was reviewed by hand + a brace-balance check only.

## Install

```bash
go get github.com/Ibrahim35pe/vazi/sdk/go   # once published; today use a replace directive
```

Local checkout:

```go
// go.mod
replace github.com/Ibrahim35pe/vazi/sdk/go => ../vazi-db/sdk/go
```

Zero dependencies (standard library only), Go 1.21+.

## Usage

```go
client, err := vazi.Connect(vazi.ConnectOptions{
    Host: "127.0.0.1", Port: 7654,
    Username: "admin", Password: os.Getenv("VAZI_PASSWORD"),
    // SchemaRevision: &rev, // pin a schema revision
})
defer client.Close()
res, err := client.Query("SELECT id, balance FROM users WHERE id = ?", int64(1))
stmt, err := client.Prepare("INSERT INTO users VALUES (?, ?, ?)")
_, err = stmt.Execute(int64(2), "Sara", vazi.MoneyOf(20000, "USD"))
err = client.Transaction(vazi.IsolationSerializable, func(tx *vazi.Client) error {
    _, err := tx.Query("UPDATE users SET balance = ? WHERE id = ?", vazi.MoneyOf(1, "USD"), int64(2))
    return err
})
err = client.Ping() // heartbeat: renews the session lease
```

Errors are `*vazi.Error` with the stable numeric `Code`.
Plain Go values map as: nil/bool/int16/int32/int64/uint64/float64/
string/[]byte/time.Time; semantic types are `Money`, `Decimal`,
`UUID`, `Json`, `Email`, `Phone`, `Percentage`, `GeoPoint`, `Date`,
`TimeOfDay`.

Plain TCP is the default. For TLS (VZP over TLS, as on the server's
`tls_require` listener), set the CA bundle PEM path: the server
certificate must chain to a CA in that bundle and match the server
name (host, or the server-name override). For the server's
generated self-signed dev certificate, pass its `cert.pem` itself
(pinning). There is no insecure/skip-verify option; a wrong CA or
wrong name fails the handshake before any VZP frame is sent.
Setting only the server name without a CA bundle is an error,
never silent plaintext.

```go
client, err := vazi.Connect(vazi.ConnectOptions{
    Host: "db.example.com", Port: 7654,
    Username: "admin", Password: os.Getenv("VAZI_PASSWORD"),
    TLSCAPath: "/path/to/ca.pem", // or the server's cert.pem (pinning)
    // TLSServerName: "db.example.com", // default: Host
})
```

## Tests (not yet run anywhere)

```bash
go test ./...                                   # unit: value/frame round-trips
VAZI_TEST_PORT=7654 VAZI_PASSWORD=... go test ./...  # + live conformance
go run ./examples
```
