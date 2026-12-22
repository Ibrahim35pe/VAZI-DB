<?php
declare(strict_types=1);

// TLS tests: a fake VZP server (subprocess; PHP has no threads)
// behind a real TLS listener with a self-signed certificate shaped
// like the server's generated dev cert (CA:FALSE, SAN
// localhost/127.0.0.1; test-only key, valid to 2036). The client
// must accept it only when pinned via $tlsCaPath, and reject a
// wrong CA, a wrong server name, and plaintext.

namespace Vazi\Tests;

use Vazi\Client;
use Vazi\ConnectOptions;
use Vazi\VaziError;
use PHPUnit\Framework\TestCase;

final class TlsTest extends TestCase
{
    private const SERVER_CERT = <<<'PEM'
-----BEGIN CERTIFICATE-----
MIIBujCCAWCgAwIBAgIUNYWIs7wSkZ4dbDF7x7yCMtb9WPUwCgYIKoZIzj0EAwIw
FDESMBAGA1UEAwwJbG9jYWxob3N0MB4XDTI2MTIyMjAwMjcyNloXDTM2MTIxOTAw
MjcyNlowFDESMBAGA1UEAwwJbG9jYWxob3N0MFkwEwYHKoZIzj0CAQYIKoZIzj0D
AQcDQgAEd/Y1OOg2FGHd9AYzpnNnSVHPN0zH/OX2iQoVUCHgUbM6Ae7X9ZyuTJ9t
cjpjdVdh0EvFV2zfyR3JZVoEi8BEMaOBjzCBjDAdBgNVHQ4EFgQU4b9ZDO/U8C8O
9TLUuqcuf76zNlowHwYDVR0jBBgwFoAU4b9ZDO/U8C8O9TLUuqcuf76zNlowLAYD
VR0RBCUwI4IJbG9jYWxob3N0hwR/AAABhxAAAAAAAAAAAAAAAAAAAAABMAwGA1Ud
EwEB/wQCMAAwDgYDVR0PAQH/BAQDAgeAMAoGCCqGSM49BAMCA0gAMEUCIQD6FlmR
uA5hGNtttmhLehXS+l0iVTgT8XQaVb2SYOmExgIgWGR4AJK35t5XfCTD9eZQam0m
Kb71SbZSldhaxmoJgcI=
-----END CERTIFICATE-----
PEM;
    private const SERVER_KEY = <<<'PEM'
-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgj5RUXN0x9Oi8Nis5
ASvpQAWwIQvFB4R9A527/Y2WKGShRANCAAR39jU46DYUYd30BjOmc2dJUc83TMf8
5faJChVQIeBRszoB7tf1nK5Mn21yOmN1V2HQS8VXbN/JHcllWgSLwEQx
-----END PRIVATE KEY-----
PEM;
    private const WRONG_CERT = <<<'PEM'
-----BEGIN CERTIFICATE-----
MIIBujCCAWCgAwIBAgIUf9lkVzHFkcwemcrxfOb3ADJ5cnMwCgYIKoZIzj0EAwIw
FDESMBAGA1UEAwwJbG9jYWxob3N0MB4XDTI2MTIyMjAwMjcyNloXDTM2MTIxOTAw
MjcyNlowFDESMBAGA1UEAwwJbG9jYWxob3N0MFkwEwYHKoZIzj0CAQYIKoZIzj0D
AQcDQgAEhFNHGMjVSRlxn4w7BUXJECW9n5G+pFQEBeX2YTQ/7XlPSnx4dZyGd0TN
1bEzGYD2gqISeTCYoy1HlvrfggGktaOBjzCBjDAdBgNVHQ4EFgQUZy3aKf8Ft/8A
flWsTheBiF2yPZAwHwYDVR0jBBgwFoAUZy3aKf8Ft/8AflWsTheBiF2yPZAwLAYD
VR0RBCUwI4IJbG9jYWxob3N0hwR/AAABhxAAAAAAAAAAAAAAAAAAAAABMAwGA1Ud
EwEB/wQCMAAwDgYDVR0PAQH/BAQDAgeAMAoGCCqGSM49BAMCA0gAMEUCIQDsVU5I
FTfFJ2iPeQo/zpBMm8aISK7B3zvQhNnHGZ1H4AIgVwmrEi2ps2AG1u8QlJtkHdAM
a/v6klhAa1MXlq/wl34=
-----END CERTIFICATE-----
PEM;

    /** @var resource|null */
    private $serverProcess = null;
    private string $tempDir = '';
    private int $port = 0;

    protected function setUp(): void
    {
        $this->tempDir = sys_get_temp_dir() . '/vazi-php-tls-' . getmypid()
            . '-' . bin2hex(random_bytes(4));
        mkdir($this->tempDir);
        $combined = $this->tempDir . '/server.pem';
        file_put_contents($combined, self::SERVER_CERT . "\n" . self::SERVER_KEY . "\n");
        $script = $this->tempDir . '/fake-server.php';
        file_put_contents($script, self::serverScript());
        $readyFile = $this->tempDir . '/ready';
        $this->serverProcess = proc_open(
            [PHP_BINARY, $script, $combined, $readyFile],
            [['pipe', 'r'], ['file', $this->tempDir . '/server.log', 'a'],
             ['file', $this->tempDir . '/server.log', 'a']],
            $pipes
        );
        self::assertIsResource($this->serverProcess, 'fake TLS server started');
        $deadline = microtime(true) + 10.0;
        while (!file_exists($readyFile)) {
            self::assertLessThan($deadline, microtime(true), 'fake TLS server ready');
            usleep(20_000);
        }
        $this->port = (int) file_get_contents($readyFile);
        self::assertGreaterThan(0, $this->port);
    }

    protected function tearDown(): void
    {
        if (is_resource($this->serverProcess)) {
            proc_terminate($this->serverProcess);
            proc_close($this->serverProcess);
            $this->serverProcess = null;
        }
        foreach (glob($this->tempDir . '/*') ?: [] as $file) {
            @unlink($file);
        }
        @rmdir($this->tempDir);
    }

    private function writePem(string $name, string $pem): string
    {
        $path = $this->tempDir . '/' . $name;
        file_put_contents($path, $pem);
        return $path;
    }

    private function options(?string $caPath): ConnectOptions
    {
        return new ConnectOptions(
            host: 'localhost',
            port: $this->port,
            timeoutSeconds: 5.0,
            tlsCaPath: $caPath,
        );
    }

    public function testTlsPinnedSelfSigned(): void
    {
        $caPath = $this->writePem('cert.pem', self::SERVER_CERT);
        $client = Client::connect($this->options($caPath));
        $client->ping();
        $client->close();

        // IP host with explicit server-name override also verifies.
        $byIp = $this->options($caPath);
        $byIp->host = '127.0.0.1';
        $byIp->tlsServerName = 'localhost';
        $client = Client::connect($byIp);
        $client->ping();
        $client->close();
    }

    public function testTlsRejectsWrongCaAndNameAndPlaintext(): void
    {
        $caPath = $this->writePem('cert.pem', self::SERVER_CERT);
        $wrongCaPath = $this->writePem('wrong.pem', self::WRONG_CERT);

        try {
            Client::connect($this->options($wrongCaPath));
            self::fail('wrong CA must fail verification');
        } catch (VaziError $e) {
            self::assertSame(1012, $e->code);
        }

        $wrongName = $this->options($caPath);
        $wrongName->tlsServerName = 'wrong.example';
        $this->expectVaziError(fn () => Client::connect($wrongName));

        $this->expectVaziError(fn () => Client::connect($this->options(null)));

        $this->expectVaziError(
            fn () => Client::connect($this->options($this->tempDir . '/missing.pem'))
        );

        // A server name alone must never silently mean plaintext.
        $nameOnly = $this->options(null);
        $nameOnly->tlsServerName = 'localhost';
        $this->expectVaziError(fn () => Client::connect($nameOnly));

        $garbage = $this->writePem('garbage.pem', 'not a pem');
        $this->expectVaziError(fn () => Client::connect($this->options($garbage)));
    }

    private function expectVaziError(callable $fn): void
    {
        try {
            $fn();
            self::fail('expected VaziError');
        } catch (VaziError $e) {
            self::assertSame(1012, $e->code);
        }
    }

    /** Fake VZP server (HELLO_OK/PONG/BYE_OK) behind TLS. */
    private static function serverScript(): string
    {
        return <<<'PHP'
<?php
declare(strict_types=1);
[, $combinedPem, $readyFile] = $argv;
$context = stream_context_create(['ssl' => [
    'local_cert' => $combinedPem,
    'disable_compression' => true,
]]);
$errno = 0;
$errstr = '';
$server = stream_socket_server(
    'tls://127.0.0.1:0', $errno, $errstr,
    STREAM_SERVER_BIND | STREAM_SERVER_LISTEN, $context
);
if ($server === false) {
    fwrite(STDERR, "bind failed: $errstr ($errno)\n");
    exit(1);
}
$name = stream_socket_get_name($server, false);
file_put_contents($readyFile, (string) substr(strrchr($name, ':'), 1));

function frame(int $type, string $payload): string
{
    $body = 'EVP1' . chr(1) . chr($type) . chr(0) . chr(0)
        . pack('N', strlen($payload)) . $payload;
    return $body . pack('N', crc32($body));
}
function readExact($conn, int $n): ?string
{
    $buf = '';
    while (strlen($buf) < $n) {
        $chunk = @fread($conn, $n - strlen($buf));
        if ($chunk === false || $chunk === '') {
            return null;
        }
        $buf .= $chunk;
    }
    return $buf;
}
function helloOk(): string
{
    $str = static fn (string $s): string => pack('N', strlen($s)) . $s;
    return pack('n', 1) . $str('vazi') . $str('3.0.0') . $str('default')
        . chr(0) . chr(0) . pack('N', 160 * 1024 * 1024)
        . chr(0) . chr(0) . chr(1);
}

$deadline = microtime(true) + 60.0;
while (microtime(true) < $deadline) {
    // @: rejected handshakes (wrong CA/plaintext) warn here.
    $conn = @stream_socket_accept($server, 5.0);
    if ($conn === false) {
        continue;
    }
    stream_set_timeout($conn, 5);
    while (true) {
        $header = readExact($conn, 12);
        if ($header === null) {
            break;
        }
        $length = unpack('N', substr($header, 8, 4))[1];
        $payload = readExact($conn, $length);
        if ($payload === null || readExact($conn, 4) === null) {
            break;
        }
        $type = ord($header[5]);
        if ($type === 1) {
            fwrite($conn, frame(101, helloOk()));
        } elseif ($type === 9) {
            fwrite($conn, frame(108, substr($payload, 0, 8) . chr(0) . chr(0)));
        } elseif ($type === 10) {
            fwrite($conn, frame(110, ''));
            break;
        } else {
            break;
        }
    }
    fclose($conn);
}
PHP;
    }
}
