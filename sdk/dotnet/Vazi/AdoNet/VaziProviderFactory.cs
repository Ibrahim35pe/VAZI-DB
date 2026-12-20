// ADO.NET provider for Vazi DB. Implemented 2026-12-20; NOT compiled
// locally (no .NET toolchain on the authoring VM) — compile/test proof
// is pending the next CI run. See ../../README.md for honest status.

using System.Data.Common;

namespace Vazi.AdoNet;

/// <summary>
/// ADO.NET provider factory. No DataAdapter/CommandBuilder support
/// (CanCreateDataAdapter stays false; those factory methods return
/// null per the base class). Call <see cref="Register"/> once at
/// startup if code resolves providers by invariant name
/// (DbProviderFactories.GetFactory("Vazi")); registration is opt-in,
/// never a side effect of loading the assembly.
/// </summary>
public sealed class VaziProviderFactory : DbProviderFactory
{
    public static readonly VaziProviderFactory Instance = new();

    public VaziProviderFactory()
    {
    }

    public override DbConnection CreateConnection() => new VaziConnection();

    public override DbCommand CreateCommand() => new VaziCommand();

    public override DbParameter CreateParameter() => new VaziParameter();

    public override DbConnectionStringBuilder CreateConnectionStringBuilder()
    {
        return new VaziConnectionStringBuilder();
    }

    /// <summary>Register with DbProviderFactories under an invariant name.</summary>
    public static void Register(string invariantName = "Vazi")
    {
        DbProviderFactories.RegisterFactory(invariantName, Instance);
    }
}
