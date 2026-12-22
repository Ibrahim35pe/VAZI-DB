// UNTESTED-NO-TOOLCHAIN: see Values.cs / README.md.

using System.Buffers.Binary;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;

namespace Vazi;

/// <summary>Error with the stable VAZI numeric code.</summary>
public sealed class VaziError : IOException
{
    public int Code { get; }

    public VaziError(int code, string message)
        : base($"[VAZI-{code}] {message}")
    {
        Code = code;
    }
}

public sealed class ConnectOptions
{
    public string Host { get; init; } = "127.0.0.1";
    public int Port { get; init; } = 7654;
    public string? Database { get; init; }
    public string? Username { get; init; }
    public string? Password { get; init; }
    public ulong? SchemaRevision { get; init; }
    public string ClientName { get; init; } = "vazi-dotnet";
    public string ClientVersion { get; init; } = "0.1.0";
    public bool AllowRetired { get; init; }
    public int MaxFrame { get; init; } = 160 * 1024 * 1024;
    public TimeSpan Timeout { get; init; } = TimeSpan.FromSeconds(10);
    /// <summary>
    /// CA bundle PEM path; when set, enables TLS (VZP over TLS)
    /// verified against that bundle. For the server's generated
    /// self-signed dev certificate, pass its cert.pem (pinning).
    /// Null = plain TCP (default). There is no insecure /
    /// skip-verify option.
    /// </summary>
    public string? TlsCaPath { get; init; }
    /// <summary>
    /// Name verified against the certificate (and sent as SNI);
    /// null = Host.
    /// </summary>
    public string? TlsServerName { get; init; }
}

public sealed record QueryResult(
    IReadOnlyList<string> Columns,
    IReadOnlyList<IReadOnlyList<object?>> Rows,
    ulong RowsAffected,
    string Message,
    ulong? PinnedRevision);

public enum Isolation
{
    Default = 0,
    ReadCommitted = 1,
    RepeatableRead = 2,
    Serializable = 3,
}

/// <summary>
/// VZP/1 client: one connection = one pinned session (revision + lease
/// + transaction). Requests are serialised. Plain TCP by default; TLS
/// with certificate verification via ConnectOptions.TlsCaPath.
/// </summary>
public sealed class VaziClient : IDisposable
{
    private const int ProtocolVersion = 1;
    private const int Hello = 1, Auth = 2, QueryMsg = 3, PrepareMsg = 4,
        ExecuteMsg = 5, BeginMsg = 6, CommitMsg = 7, RollbackMsg = 8,
        PingMsg = 9, ByeMsg = 10, ClosePreparedMsg = 11;
    private const int HelloOk = 101, AuthOk = 102, ResultBegin = 103,
        RowBatch = 104, ResultEnd = 105, PreparedMsg = 106, OkMsg = 107,
        PongMsg = 108, ErrorMsg = 109;

    private readonly TcpClient _tcp;
    private readonly Stream _stream;
    private readonly object _gate = new();
    private int _maxFrame;
    private bool _closed;

    public string? Database { get; private set; }
    public string? ServerName { get; private set; }
    public string? ServerVersion { get; private set; }
    public int NegotiatedVersion { get; private set; }
    public ulong? ActiveRevision { get; private set; }
    public string? Username { get; private set; }
    public string? Role { get; private set; }
    public ulong? PinnedRevision { get; private set; }
    public ulong? LeaseId { get; private set; }
    public bool InTransaction { get; private set; }

    private VaziClient(TcpClient tcp, Stream stream, int maxFrame)
    {
        _tcp = tcp;
        _stream = stream;
        _maxFrame = maxFrame;
    }

    /// <summary>
    /// Wrap a connected stream in TLS, verifying the server
    /// certificate against the CA bundle PEM at TlsCaPath (or the
    /// pinned self-signed cert itself) and the server name
    /// (TlsServerName, default Host). Verification is always on;
    /// the handshake completes before returning.
    /// </summary>
    private static Stream WrapTls(NetworkStream inner, ConnectOptions options)
    {
        string caPath = options.TlsCaPath!;
        string pem;
        try
        {
            pem = File.ReadAllText(caPath);
        }
        catch (Exception e) when (e is IOException or UnauthorizedAccessException)
        {
            throw new VaziError(
                1012, $"cannot read TLS CA bundle {caPath}: {e.Message}");
        }
        if (!pem.Contains("-----BEGIN CERTIFICATE-----"))
        {
            throw new VaziError(
                1012, $"no CERTIFICATE block in TLS CA bundle {caPath}");
        }
        var trustStore = new X509Certificate2Collection();
        try
        {
            trustStore.ImportFromPem(pem);
        }
        catch (CryptographicException e)
        {
            throw new VaziError(
                1012, $"cannot read TLS CA bundle {caPath}: {e.Message}");
        }
        if (trustStore.Count == 0)
        {
            throw new VaziError(
                1012, $"no CERTIFICATE block in TLS CA bundle {caPath}");
        }
        var chainPolicy = new X509ChainPolicy
        {
            TrustMode = X509ChainTrustMode.CustomRootTrust,
            // No CRL/OCSP checking (matches the server's documented
            // limit); chain + hostname verification still apply.
            RevocationMode = X509RevocationMode.NoCheck,
        };
        chainPolicy.CustomTrustStore.AddRange(trustStore);
        string serverName = string.IsNullOrEmpty(options.TlsServerName)
            ? options.Host
            : options.TlsServerName;
        var ssl = new SslStream(inner, leaveInnerStreamOpen: false);
        try
        {
            ssl.AuthenticateAsClient(new SslClientAuthenticationOptions
            {
                TargetHost = serverName,
                EnabledSslProtocols = SslProtocols.Tls12 | SslProtocols.Tls13,
                CertificateChainPolicy = chainPolicy,
            });
        }
        catch (Exception e) when (
            e is AuthenticationException or IOException)
        {
            ssl.Dispose();
            throw new VaziError(
                1012,
                $"TLS handshake/verification failed for {serverName}: {e.Message}");
        }
        return ssl;
    }

    // -- payload writer/reader (big-endian primitives) ------------------
    private sealed class Writer
    {
        private readonly List<byte> _buf = new();

        public Writer U8(int value) { _buf.Add((byte)value); return this; }
        public Writer Bool(bool value) => U8(value ? 1 : 0);

        public Writer U16(int value)
        {
            Span<byte> tmp = stackalloc byte[2];
            BinaryPrimitives.WriteUInt16BigEndian(tmp, (ushort)value);
            _buf.AddRange(tmp.ToArray());
            return this;
        }

        public Writer U32(uint value)
        {
            Span<byte> tmp = stackalloc byte[4];
            BinaryPrimitives.WriteUInt32BigEndian(tmp, value);
            _buf.AddRange(tmp.ToArray());
            return this;
        }

        public Writer U64(ulong value)
        {
            Span<byte> tmp = stackalloc byte[8];
            BinaryPrimitives.WriteUInt64BigEndian(tmp, value);
            _buf.AddRange(tmp.ToArray());
            return this;
        }

        public Writer Bytes(byte[] bytes)
        {
            U32((uint)bytes.Length);
            _buf.AddRange(bytes);
            return this;
        }

        public Writer Str(string value) => Bytes(Encoding.UTF8.GetBytes(value));

        public Writer OptU64(ulong? value)
        {
            if (value is null)
            {
                return Bool(false);
            }
            Bool(true);
            return U64(value.Value);
        }

        public Writer Values(IReadOnlyList<object?> values)
        {
            U32((uint)values.Count);
            foreach (object? value in values)
            {
                Bytes(Vazi.Values.Encode(value));
            }
            return this;
        }

        public byte[] Build() => _buf.ToArray();
    }

    private sealed class Reader
    {
        private readonly byte[] _buf;
        private int _pos;

        public Reader(byte[] buf) => _buf = buf;

        private ReadOnlySpan<byte> Take(int count)
        {
            if (_pos + count > _buf.Length)
            {
                throw new VaziError(1012, "truncated message payload");
            }
            ReadOnlySpan<byte> slice = _buf.AsSpan(_pos, count);
            _pos += count;
            return slice;
        }

        public int U8() => Take(1)[0];

        public bool Bool()
        {
            int value = U8();
            if (value > 1)
            {
                throw new VaziError(1012, $"invalid bool byte {value}");
            }
            return value == 1;
        }

        public int U16() => BinaryPrimitives.ReadUInt16BigEndian(Take(2));
        public uint U32() => BinaryPrimitives.ReadUInt32BigEndian(Take(4));
        public ulong U64() => BinaryPrimitives.ReadUInt64BigEndian(Take(8));
        public byte[] Bytes() => Take((int)U32()).ToArray();
        public string Str() => Encoding.UTF8.GetString(Bytes());
        public ulong? OptU64() => Bool() ? U64() : null;

        public List<object?> Values()
        {
            uint count = U32();
            var values = new List<object?>();
            for (uint i = 0; i < count; i++)
            {
                try
                {
                    values.Add(Vazi.Values.Decode(Bytes()));
                }
                catch (ArgumentException e)
                {
                    throw new VaziError(1012, e.Message);
                }
            }
            return values;
        }

        public void Finish()
        {
            if (_pos != _buf.Length)
            {
                throw new VaziError(1012, "trailing bytes in message payload");
            }
        }
    }

    // CRC-32 (IEEE), table-driven — same checksum as the Rust core.
    private static readonly uint[] CrcTable = BuildCrcTable();

    private static uint[] BuildCrcTable()
    {
        var table = new uint[256];
        for (uint i = 0; i < 256; i++)
        {
            uint c = i;
            for (int k = 0; k < 8; k++)
            {
                c = (c & 1) != 0 ? 0xedb88320u ^ (c >> 1) : c >> 1;
            }
            table[i] = c;
        }
        return table;
    }

    internal static uint Crc32(ReadOnlySpan<byte> data)
    {
        uint crc = 0xffffffffu;
        foreach (byte b in data)
        {
            crc = CrcTable[(crc ^ b) & 0xff] ^ (crc >> 8);
        }
        return crc ^ 0xffffffffu;
    }

    internal static byte[] EncodeFrame(int msgType, byte[] payload)
    {
        var frame = new List<byte>();
        frame.AddRange(Encoding.ASCII.GetBytes("EVP1"));
        frame.Add(ProtocolVersion);
        frame.Add((byte)msgType);
        frame.Add(0);
        frame.Add(0);
        Span<byte> tmp = stackalloc byte[4];
        BinaryPrimitives.WriteUInt32BigEndian(tmp, (uint)payload.Length);
        frame.AddRange(tmp.ToArray());
        frame.AddRange(payload);
        byte[] body = frame.ToArray();
        BinaryPrimitives.WriteUInt32BigEndian(tmp, Crc32(body));
        frame.AddRange(tmp.ToArray());
        return frame.ToArray();
    }

    private static string? RoleName(int code) => code switch
    {
        1 => "admin",
        2 => "readwrite",
        3 => "readonly",
        _ => null,
    };

    public static VaziClient Connect(ConnectOptions options)
    {
        if (options.TlsCaPath is null
            && !string.IsNullOrEmpty(options.TlsServerName))
        {
            // A server name alone must never silently mean plaintext.
            throw new VaziError(
                1012,
                "TlsServerName is set but TlsCaPath is not: TLS needs "
                + "a CA bundle (plain TCP is the default)");
        }
        var tcp = new TcpClient();
        VaziClient client;
        try
        {
            tcp.Connect(options.Host, options.Port);
            NetworkStream network = tcp.GetStream();
            network.ReadTimeout = (int)options.Timeout.TotalMilliseconds;
            network.WriteTimeout = (int)options.Timeout.TotalMilliseconds;
            Stream stream = options.TlsCaPath is null
                ? network
                : WrapTls(network, options);
            client = new VaziClient(tcp, stream, options.MaxFrame);
        }
        catch
        {
            tcp.Dispose();
            throw;
        }
        try
        {
            byte[] hello = new Writer().U16(1).U16(1)
                .Str(options.Database ?? "")
                .OptU64(options.SchemaRevision)
                .Str(options.ClientName).Str(options.ClientVersion)
                .Bool(options.AllowRetired).Build();
            var reader = new Reader(client.Request(Hello, hello, HelloOk));
            client.NegotiatedVersion = reader.U16();
            client.ServerName = reader.Str();
            client.ServerVersion = reader.Str();
            client.Database = reader.Str();
            client.ActiveRevision = reader.OptU64();
            bool authRequired = reader.Bool();
            client._maxFrame = Math.Min(client._maxFrame, (int)reader.U32());
            ulong? pinned = reader.OptU64();
            ulong? lease = reader.OptU64();
            int roleCode = reader.U8();
            reader.Finish();
            if (authRequired)
            {
                if (options.Username is null)
                {
                    throw new VaziError(
                        1010, "server requires AUTH but no username was given");
                }
                byte[] auth = new Writer().Str(options.Username)
                    .Str(options.Password ?? "").Build();
                var authReader = new Reader(client.Request(Auth, auth, AuthOk));
                client.Username = authReader.Str();
                client.Role = RoleName(authReader.U8());
                client.PinnedRevision = authReader.OptU64();
                client.LeaseId = authReader.OptU64();
                authReader.Finish();
            }
            else
            {
                client.Username = "anonymous";
                client.Role = RoleName(roleCode);
                client.PinnedRevision = pinned;
                client.LeaseId = lease;
            }
            return client;
        }
        catch
        {
            tcp.Dispose();
            throw;
        }
    }

    private byte[] ReadExact(int count)
    {
        byte[] buffer = new byte[count];
        int offset = 0;
        while (offset < count)
        {
            int read = _stream.Read(buffer, offset, count - offset);
            if (read == 0)
            {
                throw new VaziError(1012, "connection closed by server");
            }
            offset += read;
        }
        return buffer;
    }

    private (int Type, byte[] Payload) ReadFrame()
    {
        byte[] header = ReadExact(12);
        if (Encoding.ASCII.GetString(header, 0, 4) != "EVP1")
        {
            throw new VaziError(1012, "bad frame magic (not VZP/1)");
        }
        if (header[4] != ProtocolVersion)
        {
            throw new VaziError(1004, $"unsupported VZP frame version {header[4]}");
        }
        uint length = BinaryPrimitives.ReadUInt32BigEndian(header.AsSpan(8, 4));
        if (length > _maxFrame)
        {
            throw new VaziError(
                1012, $"frame payload {length} exceeds max_frame {_maxFrame}");
        }
        byte[] payload = ReadExact((int)length);
        uint expectedCrc = BinaryPrimitives.ReadUInt32BigEndian(ReadExact(4));
        var body = new byte[header.Length + payload.Length];
        header.CopyTo(body, 0);
        payload.CopyTo(body, header.Length);
        if (Crc32(body) != expectedCrc)
        {
            throw new VaziError(1012, "frame CRC32 mismatch");
        }
        return (header[5], payload);
    }

    private static VaziError DecodeError(byte[] payload)
    {
        var reader = new Reader(payload);
        return new VaziError((int)reader.U32(), reader.Str());
    }

    private byte[] Expect(int type)
    {
        (int msgType, byte[] payload) = ReadFrame();
        if (msgType == ErrorMsg)
        {
            throw DecodeError(payload);
        }
        if (msgType != type)
        {
            throw new VaziError(1012, $"unexpected message type {msgType}");
        }
        return payload;
    }

    private void Send(int msgType, byte[] payload)
    {
        if (_closed)
        {
            throw new VaziError(1012, "client is closed");
        }
        byte[] frame = EncodeFrame(msgType, payload);
        _stream.Write(frame, 0, frame.Length);
        _stream.Flush();
    }

    private byte[] Request(int msgType, byte[] payload, int expected)
    {
        Send(msgType, payload);
        return Expect(expected);
    }

    private QueryResult ReadResult()
    {
        var reader = new Reader(Expect(ResultBegin));
        uint columnCount = reader.U32();
        var columns = new List<string>();
        for (uint i = 0; i < columnCount; i++)
        {
            columns.Add(reader.Str());
        }
        reader.Finish();
        var rows = new List<IReadOnlyList<object?>>();
        while (true)
        {
            (int msgType, byte[] payload) = ReadFrame();
            if (msgType == ErrorMsg)
            {
                throw DecodeError(payload);
            }
            var frameReader = new Reader(payload);
            if (msgType == RowBatch)
            {
                uint count = frameReader.U32();
                for (uint i = 0; i < count; i++)
                {
                    rows.Add(frameReader.Values());
                }
                frameReader.Finish();
            }
            else if (msgType == ResultEnd)
            {
                ulong rowsAffected = frameReader.U64();
                string message = frameReader.Str();
                ulong totalRows = frameReader.U64();
                ulong? pinned = frameReader.OptU64();
                frameReader.Finish();
                if (totalRows != (ulong)rows.Count)
                {
                    throw new VaziError(
                        1012,
                        $"result row count mismatch: streamed {rows.Count}, "
                            + $"RESULT_END says {totalRows}");
                }
                if (pinned is not null)
                {
                    PinnedRevision = pinned;
                }
                return new QueryResult(columns, rows, rowsAffected, message, pinned);
            }
            else
            {
                throw new VaziError(
                    1012, $"unexpected message type {msgType} in result stream");
            }
        }
    }

    private void Ok(int msgType, byte[] payload)
    {
        var reader = new Reader(Request(msgType, payload, OkMsg));
        reader.Str();
        reader.U64();
        ulong? pinned = reader.OptU64();
        InTransaction = reader.Bool();
        reader.Finish();
        if (pinned is not null)
        {
            PinnedRevision = pinned;
        }
    }

    /// <summary>Run SQL with typed parameters (? / $1 placeholders).</summary>
    public QueryResult Query(string sql, params object?[] parameters)
    {
        lock (_gate)
        {
            Send(QueryMsg, new Writer().Str(sql).Values(parameters).Build());
            return ReadResult();
        }
    }

    public sealed class PreparedStatement : IDisposable
    {
        private readonly VaziClient _client;
        public ulong Id { get; }
        public uint ParamCount { get; }
        public string Sql { get; }

        internal PreparedStatement(VaziClient client, ulong id, uint paramCount, string sql)
        {
            _client = client;
            Id = id;
            ParamCount = paramCount;
            Sql = sql;
        }

        public QueryResult Execute(params object?[] parameters)
        {
            lock (_client._gate)
            {
                _client.Send(
                    ExecuteMsg,
                    new Writer().U64(Id).Values(parameters).Build());
                return _client.ReadResult();
            }
        }

        public void Dispose()
        {
            lock (_client._gate)
            {
                _client.Ok(ClosePreparedMsg, new Writer().U64(Id).Build());
            }
        }
    }

    public PreparedStatement Prepare(string sql)
    {
        lock (_gate)
        {
            var reader = new Reader(
                Request(PrepareMsg, new Writer().Str(sql).Build(), PreparedMsg));
            ulong id = reader.U64();
            uint count = reader.U32();
            reader.Finish();
            return new PreparedStatement(this, id, count, sql);
        }
    }

    public void Begin(Isolation isolation = Isolation.Default)
    {
        lock (_gate)
        {
            Ok(BeginMsg, new[] { (byte)isolation });
        }
    }

    public void Commit()
    {
        lock (_gate)
        {
            Ok(CommitMsg, Array.Empty<byte>());
        }
    }

    public void Rollback()
    {
        lock (_gate)
        {
            Ok(RollbackMsg, Array.Empty<byte>());
        }
    }

    /// <summary>Run fn in a transaction: commit on success, rollback on error.</summary>
    public T Transaction<T>(Func<VaziClient, T> fn, Isolation isolation = Isolation.Default)
    {
        Begin(isolation);
        T result;
        try
        {
            result = fn(this);
        }
        catch
        {
            try
            {
                Rollback();
            }
            catch (IOException)
            {
                // original error wins
            }
            throw;
        }
        Commit();
        return result;
    }

    /// <summary>Heartbeat: renews the session lease server-side.</summary>
    public void Ping()
    {
        ulong nonce = (ulong)DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() * 1000;
        lock (_gate)
        {
            var reader = new Reader(
                Request(PingMsg, new Writer().U64(nonce).Build(), PongMsg));
            ulong echoed = reader.U64();
            ulong? pinned = reader.OptU64();
            ulong? lease = reader.OptU64();
            reader.Finish();
            if (echoed != nonce)
            {
                throw new VaziError(1012, "PONG nonce mismatch");
            }
            if (pinned is not null)
            {
                PinnedRevision = pinned;
            }
            if (lease is not null)
            {
                LeaseId = lease;
            }
        }
    }

    public void Dispose()
    {
        lock (_gate)
        {
            if (_closed)
            {
                return;
            }
            _closed = true;
            try
            {
                _stream.ReadTimeout = 1000;
                byte[] frame = EncodeFrame(ByeMsg, Array.Empty<byte>());
                _stream.Write(frame, 0, frame.Length);
                _stream.Flush();
                ReadFrame();
            }
            catch (IOException)
            {
                // best-effort BYE
            }
            finally
            {
                _stream.Dispose();
                _tcp.Dispose();
            }
        }
    }
}
