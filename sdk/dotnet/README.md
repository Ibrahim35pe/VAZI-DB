# Vazi DB .NET SDK — UNTESTED-NO-TOOLCHAIN

> **Status: UNTESTED-NO-TOOLCHAIN.** Source-complete VZP/1 client
> mirroring the tested Rust/TypeScript/Python SDKs (framing + CRC-32,
> HELLO/AUTH, typed query params/results incl. money/decimal/uuid/
> null, prepared statements, transactions, ping, coded errors), but
> **no .NET SDK exists on the build machine**, so it has never been
> compiled or run. Unproven until `dotnet test` passes, including
> the live test. Hand-reviewed + brace-balance checked only.

## Install

```bash
dotnet add package Vazi.Database   # once published; today reference Vazi/Vazi.csproj
```

.NET 8+, zero package dependencies.

## Usage

```csharp
using Vazi;

using var client = VaziClient.Connect(new ConnectOptions
{
    Username = "admin",
    Password = Environment.GetEnvironmentVariable("VAZI_PASSWORD"),
    // SchemaRevision = 2, // pin a schema revision
});
QueryResult res = client.Query("SELECT id, balance FROM users WHERE id = ?", 1L);
using var stmt = client.Prepare("INSERT INTO users VALUES (?, ?, ?)");
stmt.Execute(2L, "Sara", Money.Of(20000, "USD"));
client.Transaction(tx =>
{
    tx.Query("UPDATE users SET balance = ? WHERE id = ?", Money.Of(1, "USD"), 2L);
    return true;
}, Isolation.Serializable);
client.Ping(); // heartbeat: renews the session lease
```

Errors are `VaziError` with the stable numeric `Code`. Plain C#
values map as: null/bool/short/int/long/ulong/double/decimal/string/
byte[]/Guid/DateOnly/TimeOnly/DateTimeOffset; semantic types are
`Money/Json/Email/Phone/Percentage/GeoPoint`. Plain TCP only — TLS
is planned (docs/VZP_PROTOCOL.md).

## Tests (not yet run anywhere)

```bash
dotnet test Vazi.Tests                                     # unit round-trips
VAZI_TEST_PORT=7654 VAZI_PASSWORD=... dotnet test Vazi.Tests  # + live
dotnet run --project examples/Basic
```
