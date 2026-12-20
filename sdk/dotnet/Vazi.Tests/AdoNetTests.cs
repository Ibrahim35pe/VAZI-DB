// ADO.NET provider tests. Written 2026-12-20, NOT run locally (no
// .NET toolchain on the authoring VM) — proof pending CI rerun.
// Unit tests need no server; the live test is gated exactly like
// ClientTests.LiveConformance (VAZI_TEST_PORT + VAZI_PASSWORD).

using System.Data;
using System.Data.SqlTypes;
using System.Numerics;
using Vazi.AdoNet;
using Xunit;

namespace Vazi.Tests;

public class AdoNetTests
{
    // ---- connection string -------------------------------------------

    [Fact]
    public void ConnectionStringDefaults()
    {
        var builder = new VaziConnectionStringBuilder();
        Assert.Equal("127.0.0.1", builder.Host);
        Assert.Equal(7654, builder.Port);
        Assert.Equal(10, builder.Timeout);
        Assert.Equal(160 * 1024 * 1024, builder.MaxFrame);
        Assert.Null(builder.Database);
        Assert.Null(builder.Username);
        Assert.Null(builder.SchemaRevision);
        Assert.False(builder.AllowRetired);
    }

    [Fact]
    public void ConnectionStringSynonymsAndCanonicalization()
    {
        var builder = new VaziConnectionStringBuilder(
            "Server=db.example;Port=7000;Database=shop;User Id=admin;"
            + "Password=s3cret;SchemaRevision=3;MaxFrame=1048576;Timeout=5");
        Assert.Equal("db.example", builder.Host);
        Assert.Equal(7000, builder.Port);
        Assert.Equal("shop", builder.Database);
        Assert.Equal("admin", builder.Username);
        Assert.Equal("s3cret", builder.Password);
        Assert.Equal<ulong?>((ulong)3, builder.SchemaRevision);
        Assert.Equal(1048576, builder.MaxFrame);
        Assert.Equal(5, builder.Timeout);
        // Stored canonically regardless of the synonym used.
        Assert.Contains("Host=db.example", builder.ConnectionString);
        Assert.Contains("Username=admin", builder.ConnectionString);
        Assert.Equal("db.example", builder["Server"]);
        Assert.True(builder.ContainsKey("user id"));
        Assert.False(builder.ContainsKey("Bogus"));
    }

    [Fact]
    public void ConnectionStringRejectsBadInput()
    {
        Assert.Throws<ArgumentException>(
            () => new VaziConnectionStringBuilder("Bogus=1"));
        Assert.Throws<ArgumentException>(
            () => new VaziConnectionStringBuilder("Port=abc"));
        Assert.Throws<ArgumentException>(
            () => new VaziConnectionStringBuilder("Port=99999"));
        Assert.Throws<ArgumentException>(
            () => new VaziConnectionStringBuilder("Port=0"));
        Assert.Throws<ArgumentException>(
            () => new VaziConnectionStringBuilder("Timeout=-1"));
        Assert.Throws<ArgumentException>(
            () => new VaziConnectionStringBuilder("MaxFrame=0"));
        Assert.Throws<ArgumentException>(
            () => new VaziConnectionStringBuilder("SchemaRevision=-2"));
    }

    [Fact]
    public void ConnectionStringPasswordWithSemicolonRoundTrips()
    {
        var builder = new VaziConnectionStringBuilder
        {
            Host = "db.example",
            Username = "admin",
            Password = "a;b=c",
        };
        var reparsed = new VaziConnectionStringBuilder(builder.ConnectionString);
        Assert.Equal("a;b=c", reparsed.Password);
        Assert.Equal("admin", reparsed.Username);
    }

    [Fact]
    public void ConnectionPropertiesBeforeOpen()
    {
        using var connection = new VaziConnection("Host=example;Port=7001");
        Assert.Equal(ConnectionState.Closed, connection.State);
        Assert.Equal("example:7001", connection.DataSource);
        Assert.Equal("", connection.Database);
        Assert.Equal("", connection.ServerVersion);
        connection.ChangeDatabase("shop");
        Assert.Equal("shop", connection.Database);
        Assert.Throws<InvalidOperationException>(
            () => connection.BeginTransaction(IsolationLevel.ReadCommitted));
    }

    [Fact]
    public void UnsupportedIsolationLevelsThrowLoudly()
    {
        using var connection = new VaziConnection();
        Assert.Throws<NotSupportedException>(
            () => connection.BeginTransaction(IsolationLevel.ReadUncommitted));
        Assert.Throws<NotSupportedException>(
            () => connection.BeginTransaction(IsolationLevel.Snapshot));
        Assert.Throws<NotSupportedException>(
            () => connection.BeginTransaction(IsolationLevel.Chaos));
    }

    // ---- parameters ----------------------------------------------------

    [Fact]
    public void ParameterCollectionBasics()
    {
        using var command = new VaziCommand("SELECT ?, ?");
        VaziParameter first = command.Parameters.AddWithValue("$1", 1L);
        command.Parameters.Add(new VaziParameter("$2", "Sara"));
        Assert.Equal(2, command.Parameters.Count);
        Assert.Same(first, command.Parameters[0]);
        Assert.Same(first, command.Parameters["$1"]);
        Assert.True(command.Parameters.Contains("$2"));
        Assert.Equal(1, command.Parameters.IndexOf("$2"));
        Assert.Equal(-1, command.Parameters.IndexOf("$9"));
        command.Parameters.Add(new VaziParameter("$3", null));
        int index = command.Parameters.IndexOf("$3");
        Assert.Equal(2, index);
        command.Parameters.RemoveAt("$3");
        Assert.Equal(2, command.Parameters.Count);
        Assert.Throws<ArgumentException>(
            () => command.Parameters.Add(new object()));
        Assert.Throws<ArgumentException>(
            () => command.Parameters.RemoveAt("$9"));
    }

    [Fact]
    public void ParameterDbTypeInferenceAndDirection()
    {
        var parameter = new VaziParameter();
        Assert.Equal(DbType.Object, parameter.DbType);
        parameter.Value = 5;
        Assert.Equal(DbType.Int32, parameter.DbType);
        parameter.Value = "text";
        Assert.Equal(DbType.String, parameter.DbType);
        parameter.DbType = DbType.Guid;
        parameter.Value = "550e8400-e29b-41d4-a716-446655440000";
        Assert.Equal(DbType.Guid, parameter.DbType); // explicit wins
        parameter.ResetDbType();
        Assert.Equal(DbType.String, parameter.DbType);
        Assert.Equal(ParameterDirection.Input, parameter.Direction);
        Assert.Throws<NotSupportedException>(
            () => parameter.Direction = ParameterDirection.Output);
        Assert.Throws<NotSupportedException>(
            () => parameter.Direction = ParameterDirection.ReturnValue);
    }

    [Fact]
    public void CommandGuards()
    {
        using var command = new VaziCommand("SELECT 1");
        Assert.Throws<InvalidOperationException>(
            () => command.ExecuteScalar());
        Assert.Throws<NotSupportedException>(
            () => command.CommandType = CommandType.StoredProcedure);
        Assert.Throws<ArgumentOutOfRangeException>(
            () => command.CommandTimeout = -1);
        command.Cancel(); // documented no-op, must not throw
        Assert.IsType<VaziParameter>(command.CreateParameter());
    }

    [Fact]
    public void ProviderFactoryCreatesProviderTypes()
    {
        VaziProviderFactory factory = VaziProviderFactory.Instance;
        Assert.IsType<VaziConnection>(factory.CreateConnection());
        Assert.IsType<VaziCommand>(factory.CreateCommand());
        Assert.IsType<VaziParameter>(factory.CreateParameter());
        Assert.IsType<VaziConnectionStringBuilder>(
            factory.CreateConnectionStringBuilder());
        Assert.False(factory.CanCreateDataAdapter);
    }

    // ---- value conversion ----------------------------------------------

    [Fact]
    public void ValueConversionToWire()
    {
        Assert.Null(ValueConversion.ToWire(null, DbType.Object));
        Assert.Null(ValueConversion.ToWire(DBNull.Value, DbType.Object));
        Assert.Equal(5L, ValueConversion.ToWire(5, DbType.Int64));
        Assert.Equal(
            (short)3, ValueConversion.ToWire((byte)3, DbType.Byte));
        Assert.Equal(1.5, ValueConversion.ToWire(1.5f, DbType.Single));
        var guid = Guid.Parse("550e8400-e29b-41d4-a716-446655440000");
        Assert.Equal(
            guid,
            ValueConversion.ToWire(
                "550e8400-e29b-41d4-a716-446655440000", DbType.Guid));
        Assert.Equal(
            12.34m, ValueConversion.ToWire("12.34", DbType.Decimal));
        var unspecified = new DateTime(2026, 12, 20, 10, 0, 0);
        var wire = (DateTimeOffset)ValueConversion.ToWire(
            unspecified, DbType.DateTime2)!;
        Assert.Equal(TimeSpan.Zero, wire.Offset); // unspecified = UTC
        Assert.Equal(10, wire.Hour);
        // BigInteger: long -> ulong -> exact decimal -> loud overflow.
        Assert.Equal(7L, ValueConversion.ToWire(
            new BigInteger(7), DbType.Object));
        Assert.Equal(ulong.MaxValue, ValueConversion.ToWire(
            new BigInteger(ulong.MaxValue), DbType.Object));
        Assert.Equal(
            (decimal)(BigInteger.One << 80),
            ValueConversion.ToWire(BigInteger.One << 80, DbType.Object));
        Assert.Throws<OverflowException>(() => ValueConversion.ToWire(
            BigInteger.One << 100, DbType.Object));
        Assert.Throws<ArgumentException>(
            () => ValueConversion.ToWire(new object(), DbType.Object));
        Assert.Equal(DbType.Currency, ValueConversion.InferDbType(
            Money.Of(1050, "USD")));
        Assert.Equal(DbType.Guid, ValueConversion.InferDbType(guid));
    }

    // ---- reader over buffered rows (no server) --------------------------

    private static VaziDataReader SampleReader()
    {
        var guid = Guid.Parse("550e8400-e29b-41d4-a716-446655440000");
        var result = new QueryResult(
            new[] { "id", "name", "amount", "uid", "big", "price", "note", "ratio" },
            new IReadOnlyList<object?>[]
            {
                new object?[]
                {
                    1L, "Sara", 12.34m, guid, ulong.MaxValue,
                    Money.Of(1050, "USD"), null, 0.5,
                },
                new object?[]
                {
                    2, null, null, null, 7UL, null, "x", 2,
                },
            },
            RowsAffected: 0,
            Message: "",
            PinnedRevision: null);
        return new VaziDataReader(result);
    }

    [Fact]
    public void ReaderGettersAndNulls()
    {
        using VaziDataReader reader = SampleReader();
        Assert.Equal(8, reader.FieldCount);
        Assert.True(reader.HasRows);
        Assert.Equal(-1, reader.RecordsAffected);
        Assert.Equal("amount", reader.GetName(2));
        Assert.Equal(2, reader.GetOrdinal("AMOUNT")); // case-insensitive
        Assert.Throws<IndexOutOfRangeException>(
            () => reader.GetOrdinal("nope"));
        Assert.Throws<InvalidOperationException>(
            () => reader.GetInt64(0)); // before Read()

        Assert.True(reader.Read());
        Assert.Equal(1L, reader.GetInt64(0));
        Assert.Equal(1, reader.GetInt32(0));
        Assert.Equal("Sara", reader.GetString(1));
        Assert.Equal("Sara", reader["name"]);
        Assert.Equal(12.34m, reader.GetDecimal(2));
        Assert.Equal(
            Guid.Parse("550e8400-e29b-41d4-a716-446655440000"),
            reader.GetGuid(3));
        Assert.Equal(ulong.MaxValue, reader.GetValue(4));
        Assert.Throws<OverflowException>(() => reader.GetInt64(4));
        Assert.Equal((decimal)ulong.MaxValue, reader.GetDecimal(4));
        Assert.Equal(Money.Of(1050, "USD"), reader.GetValue(5));
        Assert.Throws<InvalidCastException>(() => reader.GetDecimal(5));
        Assert.Throws<InvalidCastException>(() => reader.GetString(5));
        Assert.True(reader.IsDBNull(6));
        Assert.Equal(DBNull.Value, reader.GetValue(6));
        Assert.Throws<SqlNullValueException>(() => reader.GetString(6));
        Assert.Equal(0.5, reader.GetDouble(7));
        Assert.Equal(1L, reader.GetFieldValue<long>(0));
        Assert.Equal(typeof(decimal), reader.GetFieldType(2));
        Assert.Equal("DECIMAL", reader.GetDataTypeName(2));
        Assert.Equal("MONEY", reader.GetDataTypeName(5));

        Assert.True(reader.Read());
        Assert.Equal(2, reader.GetInt32(0));
        Assert.True(reader.IsDBNull(1));
        Assert.Null(reader.GetFieldValue<string>(1));
        Assert.Null(reader.GetFieldValue<decimal?>(2));
        Assert.Equal("x", reader.GetString(6));
        Assert.Equal(2.0, reader.GetDouble(7));
        // Field type inferred skipping the NULL in row 2 / row 1.
        Assert.Equal(typeof(string), reader.GetFieldType(1));
        Assert.Equal(typeof(string), reader.GetFieldType(6));

        Assert.False(reader.Read());
        Assert.False(reader.NextResult());
    }

    [Fact]
    public void ReaderBytesAndSchemaTable()
    {
        var result = new QueryResult(
            new[] { "data", "label" },
            new IReadOnlyList<object?>[]
            {
                new object?[] { new byte[] { 1, 2, 3, 4 }, "blob" },
            },
            RowsAffected: 0,
            Message: "",
            PinnedRevision: null);
        using var reader = new VaziDataReader(result);
        Assert.True(reader.Read());
        Assert.Equal(4L, reader.GetBytes(0, 0, null, 0, 0));
        var buffer = new byte[2];
        Assert.Equal(2L, reader.GetBytes(0, 1, buffer, 0, 2));
        Assert.Equal(new byte[] { 2, 3 }, buffer);
        var values = new object[2];
        Assert.Equal(2, reader.GetValues(values));
        Assert.Equal("blob", values[1]);

        DataTable schema = reader.GetSchemaTable();
        Assert.Equal(2, schema.Rows.Count);
        Assert.Equal("data", schema.Rows[0]["ColumnName"]);
        Assert.Equal(typeof(byte[]), schema.Rows[0]["DataType"]);
        Assert.Equal((int)DbType.Binary, schema.Rows[0]["ProviderType"]);
        Assert.Equal("label", schema.Rows[1]["ColumnName"]);
    }

    // ---- live (env-gated like ClientTests.LiveConformance) -------------

    [Fact]
    public void LiveAdoNet()
    {
        string? port = Environment.GetEnvironmentVariable("VAZI_TEST_PORT");
        if (port is null)
        {
            return; // skipped without a live server
        }
        var builder = new VaziConnectionStringBuilder
        {
            Port = int.Parse(port),
            Username = "admin",
            Password = Environment.GetEnvironmentVariable("VAZI_PASSWORD"),
        };
        using var connection = new VaziConnection(builder.ConnectionString);
        connection.Open();
        Assert.Equal(ConnectionState.Open, connection.State);
        Assert.False(string.IsNullOrEmpty(connection.ServerVersion));
        Assert.Contains(port, connection.DataSource);
        connection.ChangeDatabase(connection.Database); // same: no-op
        Assert.Throws<NotSupportedException>(
            () => connection.ChangeDatabase("some_other_database"));

        using (VaziCommand ddl = connection.CreateCommand())
        {
            ddl.CommandText =
                "CREATE TABLE IF NOT EXISTS ado_items "
                + "(id BIGINT PRIMARY KEY, name TEXT, amount DECIMAL(12,2), "
                + "uid UUID, note TEXT)";
            ddl.ExecuteNonQuery();
            ddl.CommandText = "DELETE FROM ado_items";
            ddl.ExecuteNonQuery();
        }

        var guid = Guid.Parse("550e8400-e29b-41d4-a716-446655440000");
        using (VaziCommand insert = connection.CreateCommand())
        {
            insert.CommandText =
                "INSERT INTO ado_items VALUES (?, ?, ?, ?, ?)";
            insert.Parameters.AddWithValue("$1", 1L);
            insert.Parameters.AddWithValue("$2", "Sara");
            insert.Parameters.AddWithValue("$3", 12.34m);
            insert.Parameters.AddWithValue("$4", guid);
            insert.Parameters.AddWithValue("$5", null);
            Assert.Equal(1, insert.ExecuteNonQuery());
        }

        // Real server-side prepare, executed twice with new values.
        using (VaziCommand prepared = connection.CreateCommand())
        {
            prepared.CommandText =
                "INSERT INTO ado_items (id, name) VALUES (?, ?)";
            prepared.Parameters.AddWithValue("?", 2L);
            prepared.Parameters.AddWithValue("?", "Omar");
            prepared.Prepare();
            Assert.Equal(1, prepared.ExecuteNonQuery());
            prepared.Parameters[0].Value = 3L;
            prepared.Parameters[1].Value = "Lina";
            Assert.Equal(1, prepared.ExecuteNonQuery());
        }

        using (VaziCommand select = connection.CreateCommand())
        {
            select.CommandText =
                "SELECT id, name, amount, uid, note FROM ado_items "
                + "WHERE id = $1";
            select.Parameters.AddWithValue("$1", 1L);
            using VaziDataReader reader = select.ExecuteReader();
            Assert.True(reader.HasRows);
            Assert.Equal(-1, reader.RecordsAffected);
            Assert.True(reader.Read());
            Assert.Equal(1L, reader.GetInt64(reader.GetOrdinal("id")));
            Assert.Equal("Sara", reader.GetString(1));
            Assert.Equal(12.34m, reader.GetDecimal(2));
            Assert.Equal(guid, reader.GetGuid(3));
            Assert.True(reader.IsDBNull(4));
            Assert.False(reader.Read());
        }

        using (VaziCommand scalar = connection.CreateCommand())
        {
            scalar.CommandText = "SELECT count(*) FROM ado_items";
            Assert.Equal(3L, Convert.ToInt64(scalar.ExecuteScalar()));
            scalar.CommandText =
                "SELECT note FROM ado_items WHERE id = 1";
            Assert.Equal(DBNull.Value, scalar.ExecuteScalar());
        }

        // Rollback discards, commit persists.
        using (VaziTransaction transaction =
               connection.BeginTransaction(IsolationLevel.Serializable))
        {
            using VaziCommand insert = connection.CreateCommand();
            insert.Transaction = transaction;
            insert.CommandText =
                "INSERT INTO ado_items (id, name) VALUES (99, 'gone')";
            insert.ExecuteNonQuery();
            transaction.Rollback();
            Assert.Throws<InvalidOperationException>(
                () => transaction.Commit());
        }
        using (VaziTransaction transaction = connection.BeginTransaction())
        {
            using VaziCommand insert = connection.CreateCommand();
            insert.Transaction = transaction;
            insert.CommandText =
                "INSERT INTO ado_items (id, name) VALUES (4, 'kept')";
            insert.ExecuteNonQuery();
            transaction.Commit();
        }
        using (VaziCommand count = connection.CreateCommand())
        {
            count.CommandText =
                "SELECT count(*) FROM ado_items WHERE id IN (4, 99)";
            Assert.Equal(1L, Convert.ToInt64(count.ExecuteScalar()));
            count.CommandText = "DELETE FROM ado_items";
            count.ExecuteNonQuery();
        }

        connection.Close();
        Assert.Equal(ConnectionState.Closed, connection.State);
    }
}
