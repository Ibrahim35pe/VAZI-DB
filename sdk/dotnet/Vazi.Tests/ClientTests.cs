// UNTESTED-NO-TOOLCHAIN: written, never run (no .NET SDK here).

using System.Numerics;
using Xunit;

namespace Vazi.Tests;

public class ClientTests
{
    [Fact]
    public void ValueRoundTrip()
    {
        Assert.Null(Values.Decode(Values.Encode(null)));
        Assert.Equal(true, Values.Decode(Values.Encode(true)));
        Assert.Equal((short)-5, Values.Decode(Values.Encode((short)-5)));
        Assert.Equal(42, Values.Decode(Values.Encode(42)));
        Assert.Equal(-9007199254740993L, Values.Decode(Values.Encode(-9007199254740993L)));
        Assert.Equal(ulong.MaxValue, Values.Decode(Values.Encode(ulong.MaxValue)));
        Assert.Equal(3.25, Values.Decode(Values.Encode(3.25)));
        Assert.Equal(123.45m, Values.Decode(Values.Encode(123.45m)));
        Assert.Equal("مرحبا", Values.Decode(Values.Encode("مرحبا")));
        Assert.Equal(
            new byte[] { 1, 2, 3 },
            (byte[])Values.Decode(Values.Encode(new byte[] { 1, 2, 3 }))!);
        var guid = Guid.Parse("550e8400-e29b-41d4-a716-446655440000");
        Assert.Equal(guid, Values.Decode(Values.Encode(guid)));
        Assert.Equal(
            Money.Of(-1050, "USD"),
            Values.Decode(Values.Encode(Money.Of(-1050, "USD"))));
        Assert.Equal(
            new Percentage(1250),
            Values.Decode(Values.Encode(new Percentage(1250))));
        Assert.Equal(
            new DateOnly(2026, 12, 19),
            Values.Decode(Values.Encode(new DateOnly(2026, 12, 19))));
        var big = new Money(-(BigInteger.One << 100), "EGP");
        Assert.Equal(big, Values.Decode(Values.Encode(big)));
    }

    /// <summary>Live conformance: VAZI_TEST_PORT + VAZI_PASSWORD.</summary>
    [Fact]
    public void LiveConformance()
    {
        string? port = Environment.GetEnvironmentVariable("VAZI_TEST_PORT");
        if (port is null)
        {
            return; // skipped without a live server
        }
        using var client = VaziClient.Connect(new ConnectOptions
        {
            Port = int.Parse(port),
            Username = "admin",
            Password = Environment.GetEnvironmentVariable("VAZI_PASSWORD"),
        });
        client.Query(
            "CREATE TABLE IF NOT EXISTS dotnet_items "
            + "(id BIGINT PRIMARY KEY, price MONEY(USD), note TEXT)");
        client.Query("DELETE FROM dotnet_items");
        using (var stmt = client.Prepare("INSERT INTO dotnet_items VALUES (?, ?, ?)"))
        {
            stmt.Execute(1L, Money.Of(1050, "USD"), null);
        }
        QueryResult res = client.Query(
            "SELECT price, note FROM dotnet_items WHERE id = ?", 1L);
        Assert.Single(res.Rows);
        Assert.Equal(Money.Of(1050, "USD"), res.Rows[0][0]);
        Assert.Null(res.Rows[0][1]);
        client.Ping();
    }
}
