# Vazi DB .NET SDK

> **Status.** The low-level `VaziClient` (VZP/1: framing + CRC-32,
> HELLO/AUTH, typed query params/results incl. money/decimal/uuid/
> null, prepared statements, transactions, ping, coded errors)
> compiled and passed in the first GitHub CI run on 2026-12-20.
> The **ADO.NET provider** (`Vazi.AdoNet`, below) was added after
> that run on a machine with **no .NET toolchain**, so it has not
> been compiled or run anywhere yet: implemented + hand-reviewed,
> compile/test proof pending the next CI rerun (`dotnet test`,
> including the env-gated live tests). **TLS support** (`TlsCaPath`,
> below) was likewise added 2026-12-22 on a machine with no .NET
> toolchain: implemented + statically reviewed, with TLS tests in
> `Vazi.Tests/TlsTests.cs`, proof pending CI. **NOT PUBLISHED** to
> NuGet.

## Install

```bash
dotnet add package Vazi.Database   # once published; today reference Vazi/Vazi.csproj
```

.NET 8+, zero package dependencies.

## Usage (low-level client)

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
`Money/Json/Email/Phone/Percentage/GeoPoint`.

Plain TCP is the default. For TLS (VZP over TLS, as on the server's
`tls_require` listener), set the CA bundle PEM path: the server
certificate must chain to a CA in that bundle and match the server
name (host, or the server-name override). For the server's
generated self-signed dev certificate, pass its `cert.pem` itself
(pinning). There is no insecure/skip-verify option; a wrong CA or
wrong name fails the handshake before any VZP frame is sent.
Setting only the server name without a CA bundle is an error,
never silent plaintext.

```csharp
using var client = VaziClient.Connect(new ConnectOptions
{
    Host = "db.example.com",
    Username = "admin",
    Password = Environment.GetEnvironmentVariable("VAZI_PASSWORD"),
    TlsCaPath = "/path/to/ca.pem", // or the server's cert.pem (pinning)
    // TlsServerName = "db.example.com", // default: Host
});
```

The ADO.NET connection string takes the same settings as
`TlsCaPath=...;TlsServerName=...` keys.

## Usage (ADO.NET provider, `Vazi.AdoNet`)

```csharp
using System.Data;
using Vazi.AdoNet;

using var conn = new VaziConnection(
    "Host=127.0.0.1;Port=7654;Database=shop;Username=admin;"
    + $"Password={Environment.GetEnvironmentVariable("VAZI_PASSWORD")}");
conn.Open();

using var cmd = conn.CreateCommand();
cmd.CommandText = "SELECT id, name, balance FROM users WHERE id = $1";
cmd.Parameters.AddWithValue("$1", 1L);
using var reader = cmd.ExecuteReader();
while (reader.Read())
{
    long id = reader.GetInt64(0);
    string name = reader.GetString(1);
    object balance = reader.GetValue(2); // Vazi.Money (minor + currency)
}

using var tx = conn.BeginTransaction(IsolationLevel.Serializable);
using var insert = conn.CreateCommand();
insert.Transaction = tx;
insert.CommandText = "INSERT INTO users VALUES (?, ?, ?)";
insert.Parameters.AddWithValue("?", 2L);
insert.Parameters.AddWithValue("?", "Sara");
insert.Parameters.AddWithValue("?", Vazi.Money.Of(20000, "USD"));
insert.ExecuteNonQuery();
tx.Commit();
```

Provider surface: `VaziConnection`, `VaziCommand`, `VaziParameter` /
`VaziParameterCollection`, `VaziDataReader`, `VaziTransaction`,
`VaziException : DbException` (with the stable VAZI `Code`; code 0 =
client-side transport failure), `VaziProviderFactory` (call
`VaziProviderFactory.Register()` to resolve via
`DbProviderFactories.GetFactory("Vazi")`), and
`VaziConnectionStringBuilder`.

Connection string keys (synonyms in parentheses; unknown keys and
invalid values throw `ArgumentException` at parse time):
`Host` (`Server`, `Address`, `Data Source`; default `127.0.0.1`),
`Port` (default `7654`), `Database` (`Initial Catalog`),
`Username` (`User Id`, `User`, `Uid`), `Password` (`Pwd`),
`SchemaRevision` (pin a schema revision), `MaxFrame` (bytes,
default 160 MiB), `Timeout` (socket seconds, default 10, `0` = no
timeout), `AllowRetired`.

Parameters are input-only (output/return direction throws) and bind
**positionally**: collection order maps to the `?`/`$n` placeholders
in the SQL, except a parameter named `$n` pins itself to position
`n` (mixing `$n` names with unnamed/`@named` ones throws; other
names are labels only — SQL is never rewritten). `Prepare()` is a
real server-side prepare; parameter count is validated at execute
time. Isolation levels: `Unspecified` (server default),
`ReadCommitted`, `RepeatableRead`, `Serializable`; anything else
throws `NotSupportedException`. Transactions are session-scoped:
every command on the connection runs inside the active transaction
whether or not `command.Transaction` is set (setting it is still
validated). `ChangeDatabase` on an open connection only accepts the
already-pinned database (the database is pinned at connect time);
open a new connection to switch.

Honest limits: results are fully buffered before `ExecuteReader`
returns (no streaming reader, one result set, `NextResult()` always
false); `Cancel()` is a documented no-op (VZP/1 has no cancel
message); `CommandTimeout` is stored/validated but not enforced
per-command — the connection-string `Timeout` governs the socket;
async methods are the `System.Data.Common` sync-over-async wrappers
(the client is synchronous; no fake async I/O); no connection
pooling and no `DataAdapter`/`CommandBuilder`. Column field types
are inferred from the first non-NULL value (the wire carries values,
not column metadata), so `GetSchemaTable()` reports unknown
size/precision/keys honestly.

### Type mapping

| Vazi value | Parameter CLR types accepted | Reader `GetValue` | Notes |
|---|---|---|---|
| NULL | `null`, `DBNull.Value` | `DBNull.Value` | typed getters throw `SqlNullValueException` |
| BOOLEAN | `bool` | `bool` | |
| SMALLINT | `byte`, `sbyte`, `short` | `short` | byte/sbyte widen to short |
| INTEGER | `ushort`, `int` | `int` | ushort widens to int |
| BIGINT | `long` | `long` | |
| UBIGINT | `uint`, `ulong` | `ulong` | `GetInt64` overflow throws; use `GetValue`/`GetDecimal` |
| DOUBLE | `float`, `double` | `double` | float widens to double |
| DECIMAL | `decimal` | `decimal` | exact; wire values beyond `System.Decimal` throw in the codec |
| TEXT | `string`, `char` | `string` | |
| BLOB | `byte[]` | `byte[]` (copy) | `GetBytes` supported |
| UUID | `Guid` | `Guid` | `GetGuid` also parses text |
| JSON | `Vazi.Json` | `Vazi.Json` | `GetString` returns the JSON text |
| DATE | `DateOnly` | `DateOnly` | `GetDateTime` = midnight UTC |
| TIME | `TimeOnly`, `TimeSpan` (< 1 day) | `TimeOnly` | |
| TIMESTAMP | `DateTimeOffset`, `DateTime` | `DateTimeOffset` (UTC) | `DateTime` Unspecified is treated as UTC; Local is converted; `GetDateTime` returns UTC |
| MONEY | `Vazi.Money` | `Vazi.Money` | `GetDecimal`/`GetString` refuse (minor units + currency, no fixed scale) |
| PERCENTAGE | `Vazi.Percentage` | `Vazi.Percentage` | `GetDecimal` = percent value (12.5% → `12.5m`) |
| EMAIL / PHONE | `Vazi.Email` / `Vazi.Phone` | same records | `GetString` returns the text |
| GEOPOINT | `Vazi.GeoPoint` | `Vazi.GeoPoint` | |
| big integers | `BigInteger`, `Int128`, `UInt128`, enums | — | fit → `long`/`ulong`; beyond UInt64 → exact `decimal` while it fits; beyond that throws `OverflowException` |

An explicitly set `DbType` coerces the parameter value with
`System.Convert` semantics and parses strings (e.g. `DbType.Guid`,
`DbType.Date`, `DbType.Decimal` with a string value;
`DbType.Binary` with a string means base64). Otherwise `DbType` is
inferred from `Value`. Reader typed getters convert with
`System.Convert` semantics and throw on overflow/NULL instead of
silently truncating.

## Tests

```bash
dotnet test Vazi.Tests                                     # unit tests
VAZI_TEST_PORT=7654 VAZI_PASSWORD=... dotnet test Vazi.Tests  # + live
dotnet run --project examples/Basic
```

Live tests (client conformance + ADO.NET create/insert/select/
reader/prepare/transaction rollback+commit/scalar/non-query) are
skipped unless `VAZI_TEST_PORT` is set, matching the existing
convention; CI runs them against a real server.
