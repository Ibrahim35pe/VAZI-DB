// UNTESTED-NO-TOOLCHAIN example. Start a server first, then:
//   VAZI_PASSWORD=<redacted>

using Vazi;

int port = int.TryParse(Environment.GetEnvironmentVariable("VAZI_PORT"), out int p)
    ? p
    : 7654;
using var client = VaziClient.Connect(new ConnectOptions
{
    Port = port,
    Username = "admin",
    Password = Environment.GetEnvironmentVariable("VAZI_PASSWORD"),
});
Console.WriteLine(
    $"connected database={client.Database} revision={client.PinnedRevision} "
    + $"role={client.Role}");
client.Query(
    "CREATE TABLE IF NOT EXISTS users "
    + "(id BIGINT PRIMARY KEY, name TEXT, balance MONEY(USD))");
client.Transaction(tx =>
{
    tx.Query("INSERT INTO users VALUES (?, ?, ?)", 1L, "Ibrahim", Money.Of(1050, "USD"));
    return true;
});
QueryResult res = client.Query("SELECT id, name, balance FROM users ORDER BY id");
foreach (var row in res.Rows)
{
    Console.WriteLine(string.Join(", ", row));
}
client.Ping();
