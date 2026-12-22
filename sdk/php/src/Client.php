<?php
declare(strict_types=1);

// UNTESTED-NO-TOOLCHAIN: see Values.php / README.md.

namespace Vazi;

/** Error with the stable VAZI numeric code. */
final class VaziError extends \RuntimeException
{
    // Exception::$code is untyped (protected, no type), and PHP property
    // types are invariant: redeclaring it as `public int $code` (e.g. via
    // constructor promotion) is a fatal error at class-load time
    // ("Type of VaziError::$code must not be defined"). Keep the property
    // untyped, widen it to public to preserve the documented $code API,
    // and type only the constructor parameter.
    /** @var int */
    public $code;

    public function __construct(int $code, string $message)
    {
        $this->code = $code;
        parent::__construct("[VAZI-$code] $message", $code);
    }
}

final class ConnectOptions
{
    public function __construct(
        public string $host = '127.0.0.1',
        public int $port = 7654,
        public ?string $database = null,
        public ?string $username = null,
        public ?string $password = null,
        public ?int $schemaRevision = null,
        public string $clientName = 'vazi-php',
        public string $clientVersion = '0.1.0',
        public bool $allowRetired = false,
        public int $maxFrame = 160 * 1024 * 1024,
        public float $timeoutSeconds = 10.0,
        // CA bundle PEM path; when set, enables TLS (VZP over TLS)
        // verified against that bundle. For the server's generated
        // self-signed dev certificate, pass its cert.pem (pinning).
        // Null = plain TCP (default). There is no insecure /
        // skip-verify option.
        public ?string $tlsCaPath = null,
        // Name verified against the certificate (and sent as SNI);
        // null = host.
        public ?string $tlsServerName = null,
    ) {
    }
}

final class QueryResult
{
    /**
     * @param string[] $columns
     * @param array<int, array<int, mixed>> $rows
     */
    public function __construct(
        public array $columns,
        public array $rows,
        public int $rowsAffected,
        public string $message,
        public ?int $pinnedRevision,
    ) {
    }
}

/** Big-endian payload writer. */
final class Writer
{
    public string $buf = '';

    public function u8(int $v): self
    {
        $this->buf .= chr($v & 0xff);
        return $this;
    }

    public function bool(bool $v): self
    {
        return $this->u8($v ? 1 : 0);
    }

    public function u16(int $v): self
    {
        $this->buf .= pack('n', $v);
        return $this;
    }

    public function u32(int $v): self
    {
        $this->buf .= pack('N', $v);
        return $this;
    }

    public function u64(int $v): self
    {
        // Big-endian u64 from a signed PHP int (ids/nonces fit in i63).
        $this->buf .= pack('NN', ($v >> 32) & 0xffffffff, $v & 0xffffffff);
        return $this;
    }

    public function bytes(string $b): self
    {
        $this->u32(strlen($b));
        $this->buf .= $b;
        return $this;
    }

    public function str(string $s): self
    {
        return $this->bytes($s);
    }

    public function optU64(?int $v): self
    {
        if ($v === null) {
            return $this->bool(false);
        }
        $this->bool(true);
        return $this->u64($v);
    }

    /** @param mixed[] $vs */
    public function values(array $vs): self
    {
        $this->u32(count($vs));
        foreach ($vs as $v) {
            $this->bytes(Values::encode($v));
        }
        return $this;
    }

    public function build(): string
    {
        return $this->buf;
    }
}

/** Big-endian payload reader. */
final class Reader
{
    private int $pos = 0;

    public function __construct(private string $buf)
    {
    }

    public function take(int $n): string
    {
        if ($this->pos + $n > strlen($this->buf)) {
            throw new VaziError(1012, 'truncated message payload');
        }
        $s = substr($this->buf, $this->pos, $n);
        $this->pos += $n;
        return $s;
    }

    public function u8(): int
    {
        return ord($this->take(1));
    }

    public function bool(): bool
    {
        $v = $this->u8();
        if ($v > 1) {
            throw new VaziError(1012, "invalid bool byte $v");
        }
        return $v === 1;
    }

    public function u16(): int
    {
        return unpack('n', $this->take(2))[1];
    }

    public function u32(): int
    {
        return unpack('N', $this->take(4))[1];
    }

    public function u64(): int
    {
        $parts = unpack('Nhi/Nlo', $this->take(8));
        return ($parts['hi'] << 32) | $parts['lo'];
    }

    public function bytes(): string
    {
        return $this->take($this->u32());
    }

    public function str(): string
    {
        return $this->bytes();
    }

    public function optU64(): ?int
    {
        return $this->bool() ? $this->u64() : null;
    }

    /** @return mixed[] */
    public function values(): array
    {
        $n = $this->u32();
        $out = [];
        for ($i = 0; $i < $n; $i++) {
            try {
                $out[] = Values::decode($this->bytes());
            } catch (\InvalidArgumentException $e) {
                throw new VaziError(1012, $e->getMessage());
            }
        }
        return $out;
    }

    public function finish(): void
    {
        if ($this->pos !== strlen($this->buf)) {
            throw new VaziError(1012, 'trailing bytes in message payload');
        }
    }
}

/**
 * VZP/1 client: one connection = one pinned session (revision + lease
 * + transaction). Plain TCP by default; TLS with certificate
 * verification via $tlsCaPath (see ConnectOptions).
 */
final class Client
{
    private const PROTOCOL_VERSION = 1;
    private const HELLO = 1;
    private const AUTH = 2;
    private const QUERY = 3;
    private const PREPARE = 4;
    private const EXECUTE = 5;
    private const BEGIN = 6;
    private const COMMIT = 7;
    private const ROLLBACK = 8;
    private const PING = 9;
    private const BYE = 10;
    private const CLOSE_PREPARED = 11;
    private const HELLO_OK = 101;
    private const AUTH_OK = 102;
    private const RESULT_BEGIN = 103;
    private const ROW_BATCH = 104;
    private const RESULT_END = 105;
    private const PREPARED = 106;
    private const OK = 107;
    private const PONG = 108;
    private const ERROR = 109;

    /** @var resource */
    private $socket;
    private int $maxFrame;
    private bool $closed = false;

    public ?string $database = null;
    public ?string $serverName = null;
    public ?string $serverVersion = null;
    public int $negotiatedVersion = 0;
    public ?int $activeRevision = null;
    public ?string $username = null;
    public ?string $role = null;
    public ?int $pinnedRevision = null;
    public ?int $leaseId = null;
    public bool $inTransaction = false;

    /** @param resource $socket */
    private function __construct($socket, int $maxFrame)
    {
        $this->socket = $socket;
        $this->maxFrame = $maxFrame;
    }

    public static function encodeFrame(int $msgType, string $payload): string
    {
        $body = 'EVP1' . chr(self::PROTOCOL_VERSION) . chr($msgType) . chr(0) . chr(0)
            . pack('N', strlen($payload)) . $payload;
        // crc32() returns a signed int; pack('N') writes its low 32 bits.
        return $body . pack('N', crc32($body));
    }

    private static function roleName(int $code): ?string
    {
        return [1 => 'admin', 2 => 'readwrite', 3 => 'readonly'][$code] ?? null;
    }

    /**
     * Open a TLS connection, verifying the server certificate
     * against the CA bundle PEM at $tlsCaPath (or the pinned
     * self-signed cert itself) and the server name ($tlsServerName,
     * default host). Verification is always on; the handshake
     * completes inside stream_socket_client().
     *
     * @return resource|false
     */
    private static function connectTls(
        ConnectOptions $options,
        int &$errno,
        string &$errstr
    ) {
        $caPath = (string) $options->tlsCaPath;
        $bundle = @file_get_contents($caPath);
        if ($bundle === false) {
            throw new VaziError(
                1012,
                "cannot read TLS CA bundle $caPath"
            );
        }
        if (!str_contains($bundle, '-----BEGIN CERTIFICATE-----')) {
            throw new VaziError(
                1012,
                "no CERTIFICATE block in TLS CA bundle $caPath"
            );
        }
        $serverName = ($options->tlsServerName !== null
            && $options->tlsServerName !== '')
            ? $options->tlsServerName : $options->host;
        $cryptoMethod = STREAM_CRYPTO_METHOD_TLSv1_2_CLIENT;
        if (defined('STREAM_CRYPTO_METHOD_TLSv1_3_CLIENT')) {
            $cryptoMethod |= STREAM_CRYPTO_METHOD_TLSv1_3_CLIENT;
        }
        $context = stream_context_create([
            'ssl' => [
                'cafile' => $caPath,
                'verify_peer' => true,
                'verify_peer_name' => true,
                'peer_name' => $serverName,
                'SNI_enabled' => true,
                'allow_self_signed' => false,
                'disable_compression' => true,
                'crypto_method' => $cryptoMethod,
            ],
        ]);
        $host = $options->host;
        if (str_contains($host, ':') && !str_starts_with($host, '[')) {
            $host = "[$host]"; // IPv6 literal
        }
        // @: a failed handshake raises a warning; convert it to the
        // VaziError thrown by connect() instead.
        return @stream_socket_client(
            "tls://$host:{$options->port}",
            $errno,
            $errstr,
            $options->timeoutSeconds,
            STREAM_CLIENT_CONNECT,
            $context
        );
    }

    public static function connect(ConnectOptions $options): self
    {
        if ($options->tlsCaPath === null
            && $options->tlsServerName !== null
            && $options->tlsServerName !== ''
        ) {
            // A server name alone must never silently mean plaintext.
            throw new VaziError(
                1012,
                'tlsServerName is set but tlsCaPath is not: TLS needs '
                . 'a CA bundle (plain TCP is the default)'
            );
        }
        $errno = 0;
        $errstr = '';
        if ($options->tlsCaPath !== null) {
            $socket = self::connectTls($options, $errno, $errstr);
        } else {
            $plainHost = $options->host;
            if (str_contains($plainHost, ':')
                && !str_starts_with($plainHost, '[')
            ) {
                $plainHost = "[$plainHost]"; // IPv6 literal
            }
            $socket = stream_socket_client(
                "tcp://$plainHost:{$options->port}",
                $errno,
                $errstr,
                $options->timeoutSeconds
            );
        }
        if ($socket === false) {
            throw new VaziError(1012, "cannot connect: $errstr ($errno)");
        }
        $secs = (int) $options->timeoutSeconds;
        stream_set_timeout($socket, $secs, (int) (($options->timeoutSeconds - $secs) * 1_000_000));
        $client = new self($socket, $options->maxFrame);
        try {
            $hello = (new Writer())->u16(1)->u16(1)
                ->str($options->database ?? '')
                ->optU64($options->schemaRevision)
                ->str($options->clientName)->str($options->clientVersion)
                ->bool($options->allowRetired)->build();
            $r = new Reader($client->request(self::HELLO, $hello, self::HELLO_OK));
            $client->negotiatedVersion = $r->u16();
            $client->serverName = $r->str();
            $client->serverVersion = $r->str();
            $client->database = $r->str();
            $client->activeRevision = $r->optU64();
            $authRequired = $r->bool();
            $client->maxFrame = min($client->maxFrame, $r->u32());
            $pinned = $r->optU64();
            $lease = $r->optU64();
            $roleCode = $r->u8();
            $r->finish();
            if ($authRequired) {
                if ($options->username === null) {
                    throw new VaziError(
                        1010,
                        'server requires AUTH but no username was given'
                    );
                }
                $auth = (new Writer())->str($options->username)
                    ->str($options->password ?? '')->build();
                $ar = new Reader($client->request(self::AUTH, $auth, self::AUTH_OK));
                $client->username = $ar->str();
                $client->role = self::roleName($ar->u8());
                $client->pinnedRevision = $ar->optU64();
                $client->leaseId = $ar->optU64();
                $ar->finish();
            } else {
                $client->username = 'anonymous';
                $client->role = self::roleName($roleCode);
                $client->pinnedRevision = $pinned;
                $client->leaseId = $lease;
            }
            return $client;
        } catch (\Throwable $e) {
            fclose($socket);
            throw $e;
        }
    }

    private function readExact(int $n): string
    {
        $buf = '';
        while (strlen($buf) < $n) {
            $chunk = fread($this->socket, $n - strlen($buf));
            if ($chunk === false || $chunk === '') {
                throw new VaziError(1012, 'connection closed by server');
            }
            $buf .= $chunk;
        }
        return $buf;
    }

    /** @return array{0: int, 1: string} */
    private function readFrame(): array
    {
        $header = $this->readExact(12);
        if (substr($header, 0, 4) !== 'EVP1') {
            throw new VaziError(1012, 'bad frame magic (not VZP/1)');
        }
        if (ord($header[4]) !== self::PROTOCOL_VERSION) {
            throw new VaziError(
                1004,
                'unsupported VZP frame version ' . ord($header[4])
            );
        }
        $length = unpack('N', substr($header, 8, 4))[1];
        if ($length > $this->maxFrame) {
            throw new VaziError(
                1012,
                "frame payload $length exceeds max_frame {$this->maxFrame}"
            );
        }
        $payload = $this->readExact($length);
        $expectedCrc = unpack('N', $this->readExact(4))[1];
        if ((crc32($header . $payload) & 0xffffffff) !== $expectedCrc) {
            throw new VaziError(1012, 'frame CRC32 mismatch');
        }
        return [ord($header[5]), $payload];
    }

    private static function decodeError(string $payload): VaziError
    {
        $r = new Reader($payload);
        return new VaziError($r->u32(), $r->str());
    }

    private function expect(int $type): string
    {
        [$msgType, $payload] = $this->readFrame();
        if ($msgType === self::ERROR) {
            throw self::decodeError($payload);
        }
        if ($msgType !== $type) {
            throw new VaziError(1012, "unexpected message type $msgType");
        }
        return $payload;
    }

    private function send(int $msgType, string $payload): void
    {
        if ($this->closed) {
            throw new VaziError(1012, 'client is closed');
        }
        $frame = self::encodeFrame($msgType, $payload);
        $written = 0;
        while ($written < strlen($frame)) {
            $n = fwrite($this->socket, substr($frame, $written));
            if ($n === false || $n === 0) {
                throw new VaziError(1012, 'failed to write to server');
            }
            $written += $n;
        }
    }

    private function request(int $msgType, string $payload, int $expected): string
    {
        $this->send($msgType, $payload);
        return $this->expect($expected);
    }

    private function readResult(): QueryResult
    {
        $r = new Reader($this->expect(self::RESULT_BEGIN));
        $ncols = $r->u32();
        $columns = [];
        for ($i = 0; $i < $ncols; $i++) {
            $columns[] = $r->str();
        }
        $r->finish();
        $rows = [];
        while (true) {
            [$msgType, $payload] = $this->readFrame();
            if ($msgType === self::ERROR) {
                throw self::decodeError($payload);
            }
            $fr = new Reader($payload);
            if ($msgType === self::ROW_BATCH) {
                $n = $fr->u32();
                for ($i = 0; $i < $n; $i++) {
                    $rows[] = $fr->values();
                }
                $fr->finish();
            } elseif ($msgType === self::RESULT_END) {
                $rowsAffected = $fr->u64();
                $message = $fr->str();
                $totalRows = $fr->u64();
                $pinned = $fr->optU64();
                $fr->finish();
                if ($totalRows !== count($rows)) {
                    throw new VaziError(
                        1012,
                        'result row count mismatch: streamed ' . count($rows)
                            . ", RESULT_END says $totalRows"
                    );
                }
                if ($pinned !== null) {
                    $this->pinnedRevision = $pinned;
                }
                return new QueryResult($columns, $rows, $rowsAffected, $message, $pinned);
            } else {
                throw new VaziError(
                    1012,
                    "unexpected message type $msgType in result stream"
                );
            }
        }
    }

    private function ok(int $msgType, string $payload): void
    {
        $r = new Reader($this->request($msgType, $payload, self::OK));
        $r->str();
        $r->u64();
        $pinned = $r->optU64();
        $this->inTransaction = $r->bool();
        $r->finish();
        if ($pinned !== null) {
            $this->pinnedRevision = $pinned;
        }
    }

    /** Run SQL with typed parameters (? / $1 placeholders). @param mixed[] $params */
    public function query(string $sql, array $params = []): QueryResult
    {
        $this->send(self::QUERY, (new Writer())->str($sql)->values($params)->build());
        return $this->readResult();
    }

    public function prepare(string $sql): PreparedStatement
    {
        $r = new Reader($this->request(
            self::PREPARE,
            (new Writer())->str($sql)->build(),
            self::PREPARED
        ));
        $id = $r->u64();
        $count = $r->u32();
        $r->finish();
        return new PreparedStatement($this, $id, $count, $sql);
    }

    /** @internal Used by PreparedStatement. @param mixed[] $params */
    public function executePrepared(int $id, array $params): QueryResult
    {
        $this->send(
            self::EXECUTE,
            (new Writer())->u64($id)->values($params)->build()
        );
        return $this->readResult();
    }

    /** @internal Used by PreparedStatement. */
    public function closePrepared(int $id): void
    {
        $this->ok(self::CLOSE_PREPARED, (new Writer())->u64($id)->build());
    }

    public function begin(string $isolation = 'default'): void
    {
        $codes = [
            'default' => 0,
            'read_committed' => 1,
            'repeatable_read' => 2,
            'serializable' => 3,
        ];
        if (!isset($codes[$isolation])) {
            throw new VaziError(1001, "unknown isolation: $isolation");
        }
        $this->ok(self::BEGIN, chr($codes[$isolation]));
    }

    public function commit(): void
    {
        $this->ok(self::COMMIT, '');
    }

    public function rollback(): void
    {
        $this->ok(self::ROLLBACK, '');
    }

    /** Run $fn in a transaction: commit on success, rollback on error. */
    public function transaction(callable $fn, string $isolation = 'default'): mixed
    {
        $this->begin($isolation);
        try {
            $result = $fn($this);
        } catch (\Throwable $e) {
            try {
                $this->rollback();
            } catch (\Throwable $ignored) {
                // original error wins
            }
            throw $e;
        }
        $this->commit();
        return $result;
    }

    /** Heartbeat: renews the session lease server-side. */
    public function ping(): void
    {
        $nonce = (int) (microtime(true) * 1_000_000);
        $r = new Reader($this->request(
            self::PING,
            (new Writer())->u64($nonce)->build(),
            self::PONG
        ));
        $echoed = $r->u64();
        $pinned = $r->optU64();
        $lease = $r->optU64();
        $r->finish();
        if ($echoed !== $nonce) {
            throw new VaziError(1012, 'PONG nonce mismatch');
        }
        if ($pinned !== null) {
            $this->pinnedRevision = $pinned;
        }
        if ($lease !== null) {
            $this->leaseId = $lease;
        }
    }

    public function close(): void
    {
        if ($this->closed) {
            return;
        }
        $this->closed = true;
        try {
            stream_set_timeout($this->socket, 1);
            fwrite($this->socket, self::encodeFrame(self::BYE, ''));
            $this->readFrame();
        } catch (\Throwable $ignored) {
            // best-effort BYE
        } finally {
            fclose($this->socket);
        }
    }
}

final class PreparedStatement
{
    public function __construct(
        private Client $client,
        public int $id,
        public int $paramCount,
        public string $sql,
    ) {
    }

    /** @param mixed[] $params */
    public function execute(array $params = []): QueryResult
    {
        return $this->client->executePrepared($this->id, $params);
    }

    public function close(): void
    {
        $this->client->closePrepared($this->id);
    }
}
