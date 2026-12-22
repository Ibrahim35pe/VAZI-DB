// TLS tests: a fake VZP server behind a real TLS listener with a
// self-signed certificate shaped like the server's generated dev
// cert (CA:FALSE, SAN localhost/127.0.0.1). The client must accept
// it only when pinned via TlsCaPath, and reject a wrong CA, a wrong
// server name, and plaintext.

using System.Buffers.Binary;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using Vazi.AdoNet;
using Xunit;

namespace Vazi.Tests;

public class TlsTests : IDisposable
{
    private readonly TcpListener _listener;
    private readonly X509Certificate2 _serverCert;
    private readonly string _tempDir;
    private readonly CancellationTokenSource _stop = new();

    public TlsTests()
    {
        _serverCert = CreateSelfSigned();
        _listener = new TcpListener(IPAddress.Loopback, 0);
        _listener.Start();
        _ = AcceptLoop();
        _tempDir = Directory.CreateTempSubdirectory("vazi-dotnet-tls-").FullName;
    }

    private int Port => ((IPEndPoint)_listener.LocalEndpoint).Port;

    public void Dispose()
    {
        _stop.Cancel();
        _listener.Stop();
        _serverCert.Dispose();
        Directory.Delete(_tempDir, recursive: true);
    }

    private static X509Certificate2 CreateSelfSigned()
    {
        using ECDsa key = ECDsa.Create(ECCurve.NamedCurves.nistP256);
        var request = new CertificateRequest(
            "CN=localhost", key, HashAlgorithmName.SHA256);
        var san = new SubjectAlternativeNameBuilder();
        san.AddDnsName("localhost");
        san.AddIpAddress(IPAddress.Loopback);
        request.CertificateExtensions.Add(san.Build());
        request.CertificateExtensions.Add(
            new X509BasicConstraintsExtension(
                certificateAuthority: false, hasPathLengthConstraint: false,
                pathLengthConstraint: 0, critical: true));
        request.CertificateExtensions.Add(
            new X509KeyUsageExtension(
                X509KeyUsageFlags.DigitalSignature, critical: true));
        return request.CreateSelfSigned(
            DateTimeOffset.UtcNow.AddHours(-1),
            DateTimeOffset.UtcNow.AddDays(1));
    }

    private static string CertPem(X509Certificate2 cert) =>
        PemEncoding.WriteString(
            "CERTIFICATE", cert.Export(X509ContentType.Cert));

    private string WritePem(string name, string pem)
    {
        string path = Path.Combine(_tempDir, name);
        File.WriteAllText(path, pem);
        return path;
    }

    private async Task AcceptLoop()
    {
        while (!_stop.IsCancellationRequested)
        {
            TcpClient tcp;
            try
            {
                tcp = await _listener.AcceptTcpClientAsync(_stop.Token);
            }
            catch (Exception)
            {
                return;
            }
            _ = Task.Run(() => Serve(tcp));
        }
    }

    /// <summary>Fake VZP server (HELLO_OK/PONG/BYE_OK) behind TLS.</summary>
    private void Serve(TcpClient tcp)
    {
        try
        {
            using (tcp)
            using (var ssl = new SslStream(tcp.GetStream()))
            {
                ssl.AuthenticateAsServer(
                    _serverCert, clientCertificateRequired: false,
                    SslProtocols.Tls12 | SslProtocols.Tls13,
                    checkCertificateRevocation: false);
                while (true)
                {
                    byte[]? header = ReadExact(ssl, 12);
                    if (header is null)
                    {
                        return;
                    }
                    int length = (int)BinaryPrimitives
                        .ReadUInt32BigEndian(header.AsSpan(8, 4));
                    byte[]? payload = ReadExact(ssl, length);
                    if (payload is null || ReadExact(ssl, 4) is null)
                    {
                        return;
                    }
                    switch (header[5])
                    {
                        case 1:
                            WriteFrame(ssl, 101, HelloOk());
                            break;
                        case 9:
                            byte[] pong = new byte[10];
                            payload.AsSpan(0, 8).CopyTo(pong);
                            WriteFrame(ssl, 108, pong);
                            break;
                        case 10:
                            WriteFrame(ssl, 110, Array.Empty<byte>());
                            return;
                        default:
                            return;
                    }
                }
            }
        }
        catch (Exception)
        {
            // Handshake/plaintext failures land here; the client
            // side asserts the rejection.
        }
    }

    private static byte[]? ReadExact(Stream stream, int count)
    {
        byte[] buffer = new byte[count];
        int offset = 0;
        while (offset < count)
        {
            int read = stream.Read(buffer, offset, count - offset);
            if (read == 0)
            {
                return null;
            }
            offset += read;
        }
        return buffer;
    }

    private static void WriteFrame(Stream stream, int type, byte[] payload)
    {
        byte[] frame = VaziClient.EncodeFrame(type, payload);
        stream.Write(frame, 0, frame.Length);
        stream.Flush();
    }

    private static byte[] HelloOk()
    {
        var buf = new List<byte>();
        void U16(int v)
        {
            Span<byte> tmp = stackalloc byte[2];
            BinaryPrimitives.WriteUInt16BigEndian(tmp, (ushort)v);
            buf.AddRange(tmp.ToArray());
        }
        void U32(uint v)
        {
            Span<byte> tmp = stackalloc byte[4];
            BinaryPrimitives.WriteUInt32BigEndian(tmp, v);
            buf.AddRange(tmp.ToArray());
        }
        void Str(string s)
        {
            byte[] bytes = Encoding.UTF8.GetBytes(s);
            U32((uint)bytes.Length);
            buf.AddRange(bytes);
        }
        U16(1);
        Str("vazi");
        Str("3.0.0");
        Str("default");
        buf.Add(0); // activeRevision: none
        buf.Add(0); // authRequired: false
        U32(160 * 1024 * 1024);
        buf.Add(0); // pinnedRevision: none
        buf.Add(0); // leaseId: none
        buf.Add(1); // role: admin
        return buf.ToArray();
    }

    private ConnectOptions Options(string? caPath) => new()
    {
        Host = "localhost",
        Port = Port,
        Timeout = TimeSpan.FromSeconds(5),
        TlsCaPath = caPath,
    };

    [Fact]
    public void TlsPinnedSelfSigned()
    {
        string caPath = WritePem("cert.pem", CertPem(_serverCert));
        using (VaziClient client = VaziClient.Connect(Options(caPath)))
        {
            client.Ping();
        }
        // IP host with explicit server-name override also verifies.
        using (VaziClient client = VaziClient.Connect(new ConnectOptions
        {
            Host = "127.0.0.1",
            Port = Port,
            Timeout = TimeSpan.FromSeconds(5),
            TlsCaPath = caPath,
            TlsServerName = "localhost",
        }))
        {
            client.Ping();
        }
    }

    [Fact]
    public void TlsRejectsWrongCaAndNameAndPlaintext()
    {
        string caPath = WritePem("cert.pem", CertPem(_serverCert));
        using X509Certificate2 other = CreateSelfSigned();
        string wrongCaPath = WritePem("wrong.pem", CertPem(other));

        Assert.Throws<VaziError>(
            () => VaziClient.Connect(Options(wrongCaPath)));
        Assert.Throws<VaziError>(() => VaziClient.Connect(new ConnectOptions
        {
            Host = "localhost",
            Port = Port,
            Timeout = TimeSpan.FromSeconds(5),
            TlsCaPath = caPath,
            TlsServerName = "wrong.example",
        }));
        Assert.ThrowsAny<Exception>(
            () => VaziClient.Connect(Options(null)));
        Assert.Throws<VaziError>(() => VaziClient.Connect(
            Options(Path.Combine(_tempDir, "missing.pem"))));
        // A server name alone must never silently mean plaintext.
        Assert.Throws<VaziError>(() => VaziClient.Connect(new ConnectOptions
        {
            Host = "localhost",
            Port = Port,
            Timeout = TimeSpan.FromSeconds(5),
            TlsServerName = "localhost",
        }));
        string garbage = WritePem("garbage.pem", "not a pem");
        Assert.Throws<VaziError>(
            () => VaziClient.Connect(Options(garbage)));
    }

    [Fact]
    public void ConnectionStringTlsKeys()
    {
        var builder = new VaziConnectionStringBuilder(
            "Host=localhost;TlsCaPath=/tmp/cert.pem;TlsServerName=db.example");
        Assert.Equal("/tmp/cert.pem", builder.TlsCaPath);
        Assert.Equal("db.example", builder.TlsServerName);
        Assert.Contains("TlsCaPath=/tmp/cert.pem", builder.ConnectionString);
    }
}
