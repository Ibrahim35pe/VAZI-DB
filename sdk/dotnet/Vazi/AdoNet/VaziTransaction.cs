// ADO.NET provider for Vazi DB. Implemented 2026-12-20; NOT compiled
// locally (no .NET toolchain on the authoring VM) — compile/test proof
// is pending the next CI run. See ../../README.md for honest status.

using System.Data;
using System.Data.Common;

namespace Vazi.AdoNet;

/// <summary>
/// ADO.NET transaction. Vazi transactions are session-scoped: every
/// command on the connection runs inside the transaction while it is
/// active, whether or not command.Transaction is set (unlike
/// SqlClient, which requires enlistment). Setting command.Transaction
/// is still validated: a completed transaction or a transaction from
/// another connection throws on execute.
///
/// Disposing an uncompleted transaction rolls it back (best effort).
/// Commit/Rollback after completion throws InvalidOperationException.
/// </summary>
public sealed class VaziTransaction : DbTransaction
{
    private readonly VaziConnection _connection;
    private bool _completed;

    internal VaziTransaction(
        VaziConnection connection, IsolationLevel isolationLevel)
    {
        _connection = connection;
        IsolationLevel = isolationLevel;
    }

    public override IsolationLevel IsolationLevel { get; }

    protected override DbConnection? DbConnection => _connection;

    public new VaziConnection Connection => _connection;

    internal bool IsCompleted => _completed;

    public override void Commit() => Complete(commit: true);

    public override void Rollback() => Complete(commit: false);

    private void Complete(bool commit)
    {
        if (_completed)
        {
            throw new InvalidOperationException(
                "Transaction has already completed.");
        }
        if (!_connection.IsOpen)
        {
            _completed = true;
            _connection.ClearTransaction(this);
            throw new InvalidOperationException(
                "Connection is closed; transaction cannot be "
                + (commit ? "committed." : "rolled back."));
        }
        try
        {
            if (commit)
            {
                _connection.Client.Commit();
            }
            else
            {
                _connection.Client.Rollback();
            }
        }
        catch (Exception e) when (e is VaziError or IOException)
        {
            throw VaziException.From(
                e, commit ? "COMMIT failed" : "ROLLBACK failed");
        }
        finally
        {
            // Even on failure the session state is no longer safely
            // retryable through this object; mark completed.
            _completed = true;
            _connection.ClearTransaction(this);
        }
    }

    protected override void Dispose(bool disposing)
    {
        if (disposing && !_completed)
        {
            try
            {
                Rollback();
            }
            catch (Exception)
            {
                // Best effort: dispose-time rollback must not throw.
            }
        }
        base.Dispose(disposing);
    }
}
