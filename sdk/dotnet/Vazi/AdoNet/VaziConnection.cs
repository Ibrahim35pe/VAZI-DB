// ADO.NET provider for Vazi DB. Implemented 2026-12-20; NOT compiled
// locally (no .NET toolchain on the authoring VM) — compile/test proof
// is pending the next CI run. See ../../README.md for honest status.

using System.Data;
using System.Diagnostics.CodeAnalysis;
using System.Data.Common;
using System.Net.Sockets;

namespace Vazi.AdoNet;

/// <summary>
/// ADO.NET connection to Vazi DB over VZP/1. One connection is one
/// pinned session (database + schema revision + lease + transaction),
/// exactly like <see cref="VaziClient"/>.
///
/// The underlying client is synchronous; the base-class async methods
/// (OpenAsync etc.) are sync-over-async wrappers provided by
/// System.Data.Common — there is no fake async I/O, and cancellation
/// tokens are only honoured before work starts.
///
/// Not thread-safe for concurrent commands (requests are serialised
/// inside the client, but ADO.NET objects should not be shared across
/// threads). No connection pooling: Open() is a real TCP connect.
/// </summary>
public sealed class VaziConnection : DbConnection
{
    private VaziConnectionStringBuilder _builder = new();
    private VaziClient? _client;
    private VaziTransaction? _activeTransaction;
    private ConnectionState _state = ConnectionState.Closed;

    public VaziConnection()
    {
    }

    public VaziConnection(string connectionString)
    {
        ConnectionString = connectionString;
    }

    [AllowNull]
    public override string ConnectionString
    {
        get => _builder.ConnectionString;
        set
        {
            if (_state != ConnectionState.Closed)
            {
                throw new InvalidOperationException(
                    "ConnectionString cannot be changed while the "
                    + "connection is open.");
            }
            // Parse first so a bad string leaves the old one intact.
            _builder = new VaziConnectionStringBuilder(value ?? string.Empty);
        }
    }

    /// <summary>
    /// Database pinned at connect time (server-reported once open;
    /// the connection-string value before that; "" if neither).
    /// </summary>
    public override string Database
    {
        get => _client?.Database ?? _builder.Database ?? string.Empty;
    }

    /// <summary>"host:port" from the connection string.</summary>
    public override string DataSource => $"{_builder.Host}:{_builder.Port}";

    /// <summary>Server-reported version once open; "" while closed.</summary>
    public override string ServerVersion => _client?.ServerVersion ?? string.Empty;

    /// <summary>Open or Closed (no Broken/Connecting states are faked).</summary>
    public override ConnectionState State => _state;

    internal bool IsOpen => _state == ConnectionState.Open && _client is not null;

    internal VaziClient Client
    {
        get => _client
            ?? throw new InvalidOperationException("Connection is closed.");
    }

    internal VaziTransaction? ActiveTransaction => _activeTransaction;

    internal void ClearTransaction(VaziTransaction transaction)
    {
        if (ReferenceEquals(_activeTransaction, transaction))
        {
            _activeTransaction = null;
        }
    }

    public override void Open()
    {
        if (_state == ConnectionState.Open)
        {
            throw new InvalidOperationException("Connection is already open.");
        }
        try
        {
            _client = VaziClient.Connect(_builder.ToConnectOptions());
        }
        catch (Exception e) when (e is VaziError or IOException or SocketException)
        {
            _client = null;
            throw VaziException.From(e, $"could not connect to {DataSource}");
        }
        _state = ConnectionState.Open;
    }

    /// <summary>
    /// Closes the connection. An active transaction is rolled back
    /// first (best effort), matching ADO.NET convention.
    /// </summary>
    public override void Close()
    {
        if (_activeTransaction is { IsCompleted: false } transaction)
        {
            try
            {
                transaction.Rollback();
            }
            catch (Exception)
            {
                // Best effort: closing must not fail because rollback did.
            }
        }
        _activeTransaction = null;
        try
        {
            _client?.Dispose();
        }
        catch (Exception)
        {
            // Best effort BYE inside the client already swallows IO errors.
        }
        _client = null;
        _state = ConnectionState.Closed;
    }

    /// <summary>
    /// While closed, sets the Database in the connection string.
    /// While open, only the already-pinned database is accepted:
    /// VZP/1 pins the database at HELLO, so switching needs a new
    /// connection — anything else throws NotSupportedException.
    /// </summary>
    public override void ChangeDatabase(string databaseName)
    {
        ArgumentNullException.ThrowIfNull(databaseName);
        if (!IsOpen)
        {
            _builder.Database = databaseName;
            return;
        }
        if (string.Equals(
                Database, databaseName, StringComparison.OrdinalIgnoreCase))
        {
            return;
        }
        throw new NotSupportedException(
            $"Cannot change database from '{Database}' to '{databaseName}' "
            + "on an open Vazi connection: the database is pinned at "
            + "connect time. Open a new VaziConnection with "
            + $"Database={databaseName}.");
    }

    protected override DbTransaction BeginDbTransaction(
        IsolationLevel isolationLevel)
    {
        Isolation mapped = isolationLevel switch
        {
            IsolationLevel.Unspecified => Isolation.Default,
            IsolationLevel.ReadCommitted => Isolation.ReadCommitted,
            IsolationLevel.RepeatableRead => Isolation.RepeatableRead,
            IsolationLevel.Serializable => Isolation.Serializable,
            _ => throw new NotSupportedException(
                $"IsolationLevel.{isolationLevel} is not supported by Vazi "
                + "(supported: Unspecified = server default, ReadCommitted, "
                + "RepeatableRead, Serializable)."),
        };
        if (!IsOpen)
        {
            throw new InvalidOperationException("Connection is closed.");
        }
        if (_activeTransaction is { IsCompleted: false }
            || Client.InTransaction)
        {
            throw new InvalidOperationException(
                "Connection already has an active transaction; nested "
                + "transactions are not supported.");
        }
        try
        {
            Client.Begin(mapped);
        }
        catch (Exception e) when (e is VaziError or IOException)
        {
            throw VaziException.From(e, "BEGIN failed");
        }
        var transaction = new VaziTransaction(this, isolationLevel);
        _activeTransaction = transaction;
        return transaction;
    }

    public new VaziTransaction BeginTransaction()
    {
        return (VaziTransaction)BeginDbTransaction(IsolationLevel.Unspecified);
    }

    public new VaziTransaction BeginTransaction(IsolationLevel isolationLevel)
    {
        return (VaziTransaction)BeginDbTransaction(isolationLevel);
    }

    protected override DbCommand CreateDbCommand()
    {
        return new VaziCommand { Connection = this };
    }

    public new VaziCommand CreateCommand()
    {
        return (VaziCommand)CreateDbCommand();
    }

    protected override void Dispose(bool disposing)
    {
        if (disposing)
        {
            Close();
        }
        base.Dispose(disposing);
    }
}
