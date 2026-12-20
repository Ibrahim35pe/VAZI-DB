// ADO.NET provider for Vazi DB. Implemented 2026-12-20; NOT compiled
// locally (no .NET toolchain on the authoring VM) — compile/test proof
// is pending the next CI run. See ../../README.md for honest status.

using System.Data.Common;

namespace Vazi.AdoNet;

/// <summary>
/// ADO.NET exception for Vazi DB. When the server reported the error,
/// <see cref="Code"/> is the stable numeric VAZI error code (same code
/// as <see cref="VaziError.Code"/>, which is the inner exception).
/// Code 0 means a client-side transport failure (connect/socket/IO)
/// where no server code exists; the original exception is inner.
/// </summary>
public sealed class VaziException : DbException
{
    /// <summary>Stable VAZI numeric error code, or 0 for transport failures.</summary>
    public int Code { get; }

    /// <summary>Same value as <see cref="Code"/> (DbException.ErrorCode).</summary>
    public override int ErrorCode => Code;

    public VaziException(VaziError error)
        : base(error.Message, error)
    {
        Code = error.Code;
    }

    public VaziException(string message, int code = 0, Exception? innerException = null)
        : base(message, innerException)
    {
        Code = code;
    }

    internal static VaziException From(Exception exception, string context)
    {
        if (exception is VaziError vaziError)
        {
            return new VaziException(vaziError);
        }
        return new VaziException($"{context}: {exception.Message}", 0, exception);
    }
}
