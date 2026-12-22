// ADO.NET provider for Vazi DB. Implemented 2026-12-20; NOT compiled
// locally (no .NET toolchain on the authoring VM) — compile/test proof
// is pending the next CI run. See ../../README.md for honest status.

using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;

namespace Vazi.AdoNet;

/// <summary>
/// Connection string builder for <see cref="VaziConnection"/>.
/// Supported keys (synonyms in parentheses, case/space/underscore
/// insensitive): Host (Server, Address, Data Source), Port,
/// Database (Initial Catalog), Username (User Id, User, Uid),
/// Password (Pwd), SchemaRevision (Revision), MaxFrame,
/// Timeout (Connect Timeout; seconds, 0 = no timeout), AllowRetired,
/// TlsCaPath (CA bundle PEM; enables verified TLS), TlsServerName.
/// Unknown keys and invalid values throw <see cref="ArgumentException"/>
/// at parse time instead of being silently ignored. Keys are stored
/// under their canonical name, so "Server=x" round-trips as "Host=x".
/// </summary>
public sealed class VaziConnectionStringBuilder : DbConnectionStringBuilder
{
    public const string DefaultHost = "127.0.0.1";
    public const int DefaultPort = 7654;
    public const int DefaultTimeoutSeconds = 10;

    /// <summary>160 MiB, matching ConnectOptions.MaxFrame.</summary>
    public const int DefaultMaxFrame = 160 * 1024 * 1024;

    private static readonly Dictionary<string, string> Synonyms = new()
    {
        ["host"] = "Host",
        ["server"] = "Host",
        ["address"] = "Host",
        ["datasource"] = "Host",
        ["port"] = "Port",
        ["database"] = "Database",
        ["initialcatalog"] = "Database",
        ["username"] = "Username",
        ["userid"] = "Username",
        ["user"] = "Username",
        ["uid"] = "Username",
        ["password"] = "Password",
        ["pwd"] = "Password",
        ["schemarevision"] = "SchemaRevision",
        ["revision"] = "SchemaRevision",
        ["maxframe"] = "MaxFrame",
        ["timeout"] = "Timeout",
        ["connecttimeout"] = "Timeout",
        ["connectiontimeout"] = "Timeout",
        ["allowretired"] = "AllowRetired",
        ["tlscapath"] = "TlsCaPath",
        ["tlsservername"] = "TlsServerName",
    };

    private const string SupportedKeys =
        "Host/Server, Port, Database, Username/User Id, Password, "
        + "SchemaRevision, MaxFrame, Timeout, AllowRetired, "
        + "TlsCaPath, TlsServerName";

    public VaziConnectionStringBuilder()
    {
    }

    public VaziConnectionStringBuilder(string connectionString)
    {
        ConnectionString = connectionString;
    }

    private static string? TryCanonicalize(string keyword)
    {
        string normalized = keyword.Replace(" ", "").Replace("_", "")
            .ToLowerInvariant();
        return Synonyms.TryGetValue(normalized, out string? canonical)
            ? canonical
            : null;
    }

    private static string Canonicalize(string keyword)
    {
        return TryCanonicalize(keyword)
            ?? throw new ArgumentException(
                $"Unsupported connection string keyword '{keyword}'. "
                + $"Supported keywords: {SupportedKeys}.",
                nameof(keyword));
    }

    [AllowNull]
    public override object this[string keyword]
    {
        get => base[Canonicalize(keyword)]!;
        set
        {
            string canonical = Canonicalize(keyword);
            if (value is null)
            {
                base.Remove(canonical);
                return;
            }
            Validate(canonical, value);
            base[canonical] = value;
        }
    }

    public override bool ContainsKey(string keyword)
    {
        string? canonical = TryCanonicalize(keyword);
        return canonical is not null && base.ContainsKey(canonical);
    }

    public override bool Remove(string keyword)
    {
        string? canonical = TryCanonicalize(keyword);
        return canonical is not null && base.Remove(canonical);
    }

    public override bool TryGetValue(
        string keyword, [NotNullWhen(true)] out object? value)
    {
        string? canonical = TryCanonicalize(keyword);
        if (canonical is null)
        {
            value = null;
            return false;
        }
        return base.TryGetValue(canonical, out value);
    }

    private static ArgumentException Invalid(string canonical, object value, string why)
    {
        return new ArgumentException(
            $"Invalid value '{value}' for connection string key "
            + $"'{canonical}': {why}.");
    }

    private static int ParseInt(string canonical, object value)
    {
        string text = Convert.ToString(value, CultureInfo.InvariantCulture) ?? "";
        if (!int.TryParse(text, NumberStyles.Integer,
                CultureInfo.InvariantCulture, out int parsed))
        {
            throw Invalid(canonical, value, "not a valid integer");
        }
        return parsed;
    }

    private static ulong ParseUlong(string canonical, object value)
    {
        string text = Convert.ToString(value, CultureInfo.InvariantCulture) ?? "";
        if (!ulong.TryParse(text, NumberStyles.Integer,
                CultureInfo.InvariantCulture, out ulong parsed))
        {
            throw Invalid(canonical, value, "not a valid unsigned integer");
        }
        return parsed;
    }

    private static bool ParseBool(string canonical, object value)
    {
        if (value is bool b)
        {
            return b;
        }
        string text = (Convert.ToString(value, CultureInfo.InvariantCulture) ?? "")
            .Trim().ToLowerInvariant();
        return text switch
        {
            "true" or "yes" or "1" => true,
            "false" or "no" or "0" => false,
            _ => throw Invalid(canonical, value, "not a valid boolean"),
        };
    }

    private static void Validate(string canonical, object value)
    {
        switch (canonical)
        {
            case "Host":
                if (string.IsNullOrWhiteSpace(
                        Convert.ToString(value, CultureInfo.InvariantCulture)))
                {
                    throw Invalid(canonical, value, "host must not be empty");
                }
                break;
            case "Port":
            {
                int port = ParseInt(canonical, value);
                if (port < 1 || port > 65535)
                {
                    throw Invalid(canonical, value, "port must be 1-65535");
                }
                break;
            }
            case "MaxFrame":
                if (ParseInt(canonical, value) <= 0)
                {
                    throw Invalid(canonical, value, "max frame must be positive");
                }
                break;
            case "Timeout":
                if (ParseInt(canonical, value) < 0)
                {
                    throw Invalid(
                        canonical, value,
                        "timeout (seconds) must be >= 0; 0 means no timeout");
                }
                break;
            case "SchemaRevision":
                ParseUlong(canonical, value);
                break;
            case "AllowRetired":
                ParseBool(canonical, value);
                break;
            case "TlsCaPath":
            case "TlsServerName":
                if (string.IsNullOrWhiteSpace(
                        Convert.ToString(value, CultureInfo.InvariantCulture)))
                {
                    throw Invalid(canonical, value, "value must not be empty");
                }
                break;
        }
    }

    private string? GetStringOrNull(string canonical)
    {
        return base.TryGetValue(canonical, out object? value)
            ? Convert.ToString(value, CultureInfo.InvariantCulture)
            : null;
    }

    private void SetStringOrRemove(string canonical, string? value)
    {
        if (value is null)
        {
            base.Remove(canonical);
        }
        else
        {
            this[canonical] = value;
        }
    }

    /// <summary>Server host. Default 127.0.0.1.</summary>
    public string Host
    {
        get => GetStringOrNull("Host") ?? DefaultHost;
        set => this["Host"] = value;
    }

    /// <summary>Server port. Default 7654.</summary>
    public int Port
    {
        get => base.TryGetValue("Port", out object? value)
            ? ParseInt("Port", value!)
            : DefaultPort;
        set => this["Port"] = value;
    }

    /// <summary>Database name pinned at connect time; null = server default.</summary>
    public string? Database
    {
        get => GetStringOrNull("Database");
        set => SetStringOrRemove("Database", value);
    }

    public string? Username
    {
        get => GetStringOrNull("Username");
        set => SetStringOrRemove("Username", value);
    }

    public string? Password
    {
        get => GetStringOrNull("Password");
        set => SetStringOrRemove("Password", value);
    }

    /// <summary>Pin a schema revision for the session; null = active revision.</summary>
    public ulong? SchemaRevision
    {
        get => base.TryGetValue("SchemaRevision", out object? value)
            ? ParseUlong("SchemaRevision", value!)
            : null;
        set
        {
            if (value is null)
            {
                base.Remove("SchemaRevision");
            }
            else
            {
                this["SchemaRevision"] = value.Value;
            }
        }
    }

    /// <summary>Max VZP/1 frame size in bytes. Default 160 MiB.</summary>
    public int MaxFrame
    {
        get => base.TryGetValue("MaxFrame", out object? value)
            ? ParseInt("MaxFrame", value!)
            : DefaultMaxFrame;
        set => this["MaxFrame"] = value;
    }

    /// <summary>
    /// Socket connect/read/write timeout in seconds. Default 10.
    /// 0 means no timeout. This is also the effective command timeout:
    /// VZP/1 has no per-command timeout (see VaziCommand.CommandTimeout).
    /// </summary>
    public int Timeout
    {
        get => base.TryGetValue("Timeout", out object? value)
            ? ParseInt("Timeout", value!)
            : DefaultTimeoutSeconds;
        set => this["Timeout"] = value;
    }

    /// <summary>Allow pinning a retired schema revision. Default false.</summary>
    public bool AllowRetired
    {
        get => base.TryGetValue("AllowRetired", out object? value)
            && ParseBool("AllowRetired", value!);
        set => this["AllowRetired"] = value;
    }

    /// <summary>
    /// CA bundle PEM path; when set, enables TLS verified against
    /// that bundle (pin the server's self-signed cert.pem for dev).
    /// Null = plain TCP. No insecure/skip-verify option exists.
    /// </summary>
    public string? TlsCaPath
    {
        get => GetStringOrNull("TlsCaPath");
        set => SetStringOrRemove("TlsCaPath", value);
    }

    /// <summary>Name verified against the TLS certificate; null = Host.</summary>
    public string? TlsServerName
    {
        get => GetStringOrNull("TlsServerName");
        set => SetStringOrRemove("TlsServerName", value);
    }

    internal ConnectOptions ToConnectOptions()
    {
        return new ConnectOptions
        {
            Host = Host,
            Port = Port,
            Database = string.IsNullOrEmpty(Database) ? null : Database,
            Username = string.IsNullOrEmpty(Username) ? null : Username,
            Password = Password,
            SchemaRevision = SchemaRevision,
            MaxFrame = MaxFrame,
            AllowRetired = AllowRetired,
            TlsCaPath = string.IsNullOrEmpty(TlsCaPath) ? null : TlsCaPath,
            TlsServerName = string.IsNullOrEmpty(TlsServerName)
                ? null
                : TlsServerName,
            Timeout = Timeout == 0
                ? System.Threading.Timeout.InfiniteTimeSpan
                : TimeSpan.FromSeconds(Timeout),
        };
    }
}
