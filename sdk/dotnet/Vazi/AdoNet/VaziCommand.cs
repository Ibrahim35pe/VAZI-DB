// ADO.NET provider for Vazi DB. Implemented 2026-12-20; NOT compiled
// locally (no .NET toolchain on the authoring VM) — compile/test proof
// is pending the next CI run. See ../../README.md for honest status.

using System.Data;
using System.Diagnostics.CodeAnalysis;
using System.Data.Common;

namespace Vazi.AdoNet;

/// <summary>
/// ADO.NET command. CommandText is SQL sent unchanged to the server
/// with ? / $n placeholders; parameters bind positionally (see
/// <see cref="VaziParameter"/>). Only CommandType.Text is supported.
///
/// Honest limits:
/// - Results are fully buffered by the client before ExecuteReader
///   returns; the reader walks the buffered rows (no streaming).
/// - Prepare() is a real server-side prepare (VZP/1 PREPARE); the
///   prepared statement is re-created automatically if the connection
///   is reopened or replaced, and dropped when CommandText changes.
/// - Cancel() is a documented no-op: VZP/1 has no cancel message, so
///   a running command cannot be interrupted from another thread.
/// - CommandTimeout is stored and validated but not enforced
///   per-command (no such knob in VZP/1); the connection-string
///   Timeout governs socket read/write instead. 0 = connection default.
/// - Async methods are the System.Data.Common sync-over-async
///   wrappers; no fake async I/O.
/// </summary>
public sealed class VaziCommand : DbCommand
{
    private readonly VaziParameterCollection _parameters = new();
    private VaziConnection? _connection;
    private VaziTransaction? _transaction;
    private string _commandText = string.Empty;
    private CommandType _commandType = CommandType.Text;
    private int _commandTimeout;
    private VaziClient.PreparedStatement? _prepared;
    private VaziClient? _preparedClient;
    private string? _preparedText;
    private bool _userPrepared;

    public VaziCommand()
    {
    }

    public VaziCommand(string commandText)
    {
        CommandText = commandText;
    }

    public VaziCommand(string commandText, VaziConnection? connection)
    {
        CommandText = commandText;
        Connection = connection;
    }

    public VaziCommand(
        string commandText, VaziConnection? connection,
        VaziTransaction? transaction)
    {
        CommandText = commandText;
        Connection = connection;
        Transaction = transaction;
    }

    [AllowNull]
    public override string CommandText
    {
        get => _commandText;
        set
        {
            string text = value ?? string.Empty;
            if (!string.Equals(text, _commandText, StringComparison.Ordinal))
            {
                DropPrepared();
                _userPrepared = false;
            }
            _commandText = text;
        }
    }

    /// <summary>Stored/validated, not enforced per-command (see class docs).</summary>
    public override int CommandTimeout
    {
        get => _commandTimeout;
        set
        {
            if (value < 0)
            {
                throw new ArgumentOutOfRangeException(
                    nameof(value), value, "CommandTimeout must be >= 0.");
            }
            _commandTimeout = value;
        }
    }

    public override CommandType CommandType
    {
        get => _commandType;
        set
        {
            if (value != CommandType.Text)
            {
                throw new NotSupportedException(
                    $"CommandType.{value} is not supported; Vazi commands "
                    + "are SQL text only.");
            }
            _commandType = value;
        }
    }

    protected override DbConnection? DbConnection
    {
        get => _connection;
        set
        {
            if (value is not null and not VaziConnection)
            {
                throw new ArgumentException(
                    "VaziCommand.Connection must be a VaziConnection.",
                    nameof(value));
            }
            if (!ReferenceEquals(_connection, value))
            {
                DropPrepared();
            }
            _connection = (VaziConnection?)value;
        }
    }

    public new VaziConnection? Connection
    {
        get => _connection;
        set => DbConnection = value;
    }

    protected override DbParameterCollection DbParameterCollection
        => _parameters;

    public new VaziParameterCollection Parameters => _parameters;

    protected override DbTransaction? DbTransaction
    {
        get => _transaction;
        set
        {
            if (value is not null and not VaziTransaction)
            {
                throw new ArgumentException(
                    "VaziCommand.Transaction must be a VaziTransaction.",
                    nameof(value));
            }
            _transaction = (VaziTransaction?)value;
        }
    }

    public new VaziTransaction? Transaction
    {
        get => _transaction;
        set => DbTransaction = value;
    }

    public override bool DesignTimeVisible { get; set; }

    /// <summary>Stored for compatibility; there is no DataAdapter support.</summary>
    public override UpdateRowSource UpdatedRowSource { get; set; }
        = UpdateRowSource.None;

    /// <summary>
    /// Documented no-op: VZP/1 has no cancel message, so a running
    /// command cannot be interrupted. Kept non-throwing so frameworks
    /// that call Cancel() in cleanup paths do not break.
    /// </summary>
    public override void Cancel()
    {
    }

    protected override DbParameter CreateDbParameter() => CreateParameter();

    public new VaziParameter CreateParameter() => new();

    /// <summary>
    /// Real server-side prepare (VZP/1 PREPARE). Requires an open
    /// connection and non-empty CommandText. Parameter count is
    /// validated against the server-reported count at execute time,
    /// so parameters may be added before or after Prepare().
    /// </summary>
    public override void Prepare()
    {
        VaziConnection connection = RequireOpenConnection();
        RequireCommandText();
        DropPrepared();
        try
        {
            _prepared = connection.Client.Prepare(_commandText);
        }
        catch (Exception e) when (e is VaziError or IOException)
        {
            throw VaziException.From(e, "PREPARE failed");
        }
        _preparedClient = connection.Client;
        _preparedText = _commandText;
        _userPrepared = true;
    }

    private void DropPrepared()
    {
        if (_prepared is not null)
        {
            try
            {
                _prepared.Dispose();
            }
            catch (Exception)
            {
                // Best effort: the session may already be gone.
            }
            _prepared = null;
            _preparedClient = null;
            _preparedText = null;
        }
    }

    private VaziConnection RequireOpenConnection()
    {
        if (_connection is null)
        {
            throw new InvalidOperationException(
                "Command has no connection; set Connection first.");
        }
        if (!_connection.IsOpen)
        {
            throw new InvalidOperationException("Connection is closed.");
        }
        return _connection;
    }

    private void RequireCommandText()
    {
        if (string.IsNullOrWhiteSpace(_commandText))
        {
            throw new InvalidOperationException("CommandText is empty.");
        }
    }

    private void ValidateTransaction(VaziConnection connection)
    {
        if (_transaction is null)
        {
            // Session-scoped transaction: commands run inside the
            // connection's active transaction regardless (documented
            // deviation from SqlClient enlistment rules).
            return;
        }
        if (_transaction.IsCompleted)
        {
            throw new InvalidOperationException(
                "Command.Transaction has already completed.");
        }
        if (!ReferenceEquals(_transaction.Connection, connection))
        {
            throw new InvalidOperationException(
                "Command.Transaction belongs to a different connection.");
        }
    }

    private static bool TryDollarPosition(string name, out int position)
    {
        position = 0;
        if (name.Length < 2 || name[0] != '$')
        {
            return false;
        }
        for (int i = 1; i < name.Length; i++)
        {
            if (!char.IsDigit(name[i]))
            {
                return false;
            }
        }
        return int.TryParse(name.Substring(1), out position) && position >= 1;
    }

    private object?[] BindParameters()
    {
        IReadOnlyList<VaziParameter> parameters = _parameters.Items;
        bool anyDollar = false;
        int maxPosition = 0;
        foreach (VaziParameter parameter in parameters)
        {
            if (TryDollarPosition(parameter.ParameterName, out int position))
            {
                anyDollar = true;
                maxPosition = Math.Max(maxPosition, position);
            }
        }

        var wire = new object?[anyDollar ? maxPosition : parameters.Count];
        var filled = new bool[wire.Length];
        for (int i = 0; i < parameters.Count; i++)
        {
            VaziParameter parameter = parameters[i];
            int slot;
            if (anyDollar)
            {
                if (!TryDollarPosition(parameter.ParameterName, out int position))
                {
                    throw new InvalidOperationException(
                        $"Parameter '{parameter.ParameterName}' has no $n "
                        + "position, but other parameters do; do not mix "
                        + "$n-named parameters with unnamed/@named ones.");
                }
                slot = position - 1;
            }
            else
            {
                slot = i;
            }
            if (filled[slot])
            {
                throw new InvalidOperationException(
                    $"Duplicate parameter position ${slot + 1}.");
            }
            filled[slot] = true;
            try
            {
                wire[slot] = ValueConversion.ToWire(
                    parameter.Value, parameter.DbType);
            }
            catch (Exception e) when (
                e is FormatException or OverflowException
                    or InvalidCastException or ArgumentException)
            {
                string label = parameter.ParameterName.Length > 0
                    ? $"'{parameter.ParameterName}'"
                    : $"at position {slot + 1}";
                throw new InvalidCastException(
                    $"Parameter {label}: {e.Message}", e);
            }
        }
        for (int i = 0; i < filled.Length; i++)
        {
            if (!filled[i])
            {
                throw new InvalidOperationException(
                    $"No parameter supplied for position ${i + 1}.");
            }
        }
        return wire;
    }

    private QueryResult ExecuteCore()
    {
        VaziConnection connection = RequireOpenConnection();
        RequireCommandText();
        ValidateTransaction(connection);
        object?[] wire = BindParameters();
        try
        {
            if (_userPrepared)
            {
                if (_prepared is null
                    || !ReferenceEquals(_preparedClient, connection.Client)
                    || !string.Equals(
                        _preparedText, _commandText, StringComparison.Ordinal))
                {
                    // Connection was reopened/replaced since Prepare():
                    // prepared statements are session-scoped, re-prepare.
                    Prepare();
                }
                if (wire.Length != _prepared!.ParamCount)
                {
                    throw new InvalidOperationException(
                        $"Prepared statement expects {_prepared.ParamCount} "
                        + $"parameter(s) but {wire.Length} were supplied.");
                }
                return _prepared.Execute(wire);
            }
            return connection.Client.Query(_commandText, wire);
        }
        catch (Exception e) when (e is VaziError or IOException)
        {
            throw VaziException.From(e, "command execution failed");
        }
    }

    /// <summary>
    /// Executes and returns rows affected (clamped to Int32.MaxValue).
    /// For SELECT this is whatever the server reports (typically 0);
    /// use ExecuteReader/ExecuteScalar for queries.
    /// </summary>
    public override int ExecuteNonQuery()
    {
        QueryResult result = ExecuteCore();
        return (int)Math.Min(result.RowsAffected, (ulong)int.MaxValue);
    }

    /// <summary>
    /// First column of the first row; null if there are no rows,
    /// DBNull.Value if the value is SQL NULL. Semantic values
    /// (Money, Json, ...) are returned as their Vazi record types.
    /// </summary>
    public override object? ExecuteScalar()
    {
        QueryResult result = ExecuteCore();
        if (result.Rows.Count == 0 || result.Columns.Count == 0
            || result.Rows[0].Count == 0)
        {
            return null;
        }
        return result.Rows[0][0] ?? DBNull.Value;
    }

    protected override DbDataReader ExecuteDbDataReader(
        CommandBehavior behavior)
    {
        QueryResult result = ExecuteCore();
        IReadOnlyList<IReadOnlyList<object?>> rows = result.Rows;
        if ((behavior & CommandBehavior.SchemaOnly) != 0)
        {
            rows = Array.Empty<IReadOnlyList<object?>>();
        }
        else if ((behavior & CommandBehavior.SingleRow) != 0
            && rows.Count > 1)
        {
            rows = rows.Take(1).ToList();
        }
        // SingleResult/SequentialAccess/KeyInfo: accepted and ignored.
        // Results are buffered, there is only ever one result set, and
        // the server does not report key metadata to the client.
        var effective = new QueryResult(
            result.Columns, rows, result.RowsAffected, result.Message,
            result.PinnedRevision);
        VaziConnection? closeOnReaderClose
            = (behavior & CommandBehavior.CloseConnection) != 0
                ? _connection
                : null;
        return new VaziDataReader(effective, closeOnReaderClose);
    }

    public new VaziDataReader ExecuteReader()
    {
        return (VaziDataReader)ExecuteDbDataReader(CommandBehavior.Default);
    }

    public new VaziDataReader ExecuteReader(CommandBehavior behavior)
    {
        return (VaziDataReader)ExecuteDbDataReader(behavior);
    }

    protected override void Dispose(bool disposing)
    {
        if (disposing)
        {
            DropPrepared();
            _userPrepared = false;
        }
        base.Dispose(disposing);
    }
}
