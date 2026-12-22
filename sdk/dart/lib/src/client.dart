// UNTESTED-NO-TOOLCHAIN: see values.dart / README.md.

import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'values.dart';

/// Error with the stable VAZI numeric code.
class VaziError implements Exception {
  final int code;
  final String message;

  const VaziError(this.code, this.message);

  @override
  String toString() => '[VAZI-$code] $message';
}

class ConnectOptions {
  final String host;
  final int port;
  final String? database;
  final String? username;
  final String? password;
  final int? schemaRevision;
  final String clientName;
  final String clientVersion;
  final bool allowRetired;
  final int maxFrame;
  /// Connect timeout.
  final Duration timeout;
  /// Total per-request read deadline (request sent -> full
  /// response read). Defaults to [timeout] when null;
  /// `Duration.zero` disables it. On expiry the socket is
  /// destroyed — a late response would desynchronise the
  /// protocol — and the client must be reconnected.
  final Duration? readTimeout;
  /// CA bundle PEM path; when set, enables TLS (VZP over TLS)
  /// verified against that bundle. For the server's generated
  /// self-signed dev certificate, pass its cert.pem (pinning).
  /// Null = plain TCP (default). There is no insecure /
  /// skip-verify option.
  final String? tlsCaPath;
  /// Name verified against the certificate (and sent as SNI);
  /// null = host.
  final String? tlsServerName;

  const ConnectOptions({
    this.host = '127.0.0.1',
    this.port = 7654,
    this.database,
    this.username,
    this.password,
    this.schemaRevision,
    this.clientName = 'vazi-dart',
    this.clientVersion = '0.1.0',
    this.allowRetired = false,
    this.maxFrame = 160 * 1024 * 1024,
    this.timeout = const Duration(seconds: 10),
    this.readTimeout,
    this.tlsCaPath,
    this.tlsServerName,
  });
}

class QueryResult {
  final List<String> columns;
  final List<List<Object?>> rows;
  final int rowsAffected;
  final String message;
  final int? pinnedRevision;

  const QueryResult(
    this.columns,
    this.rows,
    this.rowsAffected,
    this.message,
    this.pinnedRevision,
  );
}

enum Isolation {
  defaultLevel(0),
  readCommitted(1),
  repeatableRead(2),
  serializable(3);

  final int code;
  const Isolation(this.code);
}

class _Writer {
  final BytesBuilder _buf = BytesBuilder();

  _Writer u8(int value) {
    _buf.addByte(value);
    return this;
  }

  _Writer boolean(bool value) => u8(value ? 1 : 0);

  _Writer u16(int value) {
    final data = ByteData(2)..setUint16(0, value, Endian.big);
    _buf.add(data.buffer.asUint8List());
    return this;
  }

  _Writer u32(int value) {
    final data = ByteData(4)..setUint32(0, value, Endian.big);
    _buf.add(data.buffer.asUint8List());
    return this;
  }

  _Writer u64(int value) {
    final data = ByteData(8)..setUint64(0, value, Endian.big);
    _buf.add(data.buffer.asUint8List());
    return this;
  }

  _Writer bytes(Uint8List bytes) {
    u32(bytes.length);
    _buf.add(bytes);
    return this;
  }

  _Writer string(String value) =>
      bytes(Uint8List.fromList(utf8.encode(value)));

  _Writer optU64(int? value) {
    if (value == null) {
      return boolean(false);
    }
    boolean(true);
    return u64(value);
  }

  _Writer values(List<Object?> values) {
    u32(values.length);
    for (final value in values) {
      bytes(Values.encode(value));
    }
    return this;
  }

  Uint8List build() => _buf.toBytes();
}

class _Reader {
  final Uint8List _buf;
  int _pos = 0;

  _Reader(this._buf);

  Uint8List take(int count) {
    if (_pos + count > _buf.length) {
      throw const VaziError(1012, 'truncated message payload');
    }
    final slice = _buf.sublist(_pos, _pos + count);
    _pos += count;
    return slice;
  }

  int u8() => take(1)[0];

  bool boolean() {
    final value = u8();
    if (value > 1) {
      throw VaziError(1012, 'invalid bool byte $value');
    }
    return value == 1;
  }

  int u16() => ByteData.sublistView(take(2)).getUint16(0, Endian.big);
  int u32() => ByteData.sublistView(take(4)).getUint32(0, Endian.big);
  int u64() => ByteData.sublistView(take(8)).getUint64(0, Endian.big);
  Uint8List bytes() => take(u32());
  String string() => utf8.decode(bytes());
  int? optU64() => boolean() ? u64() : null;

  List<Object?> values() {
    final count = u32();
    final values = <Object?>[];
    for (var i = 0; i < count; i++) {
      try {
        values.add(Values.decode(bytes()));
      } on ArgumentError catch (e) {
        throw VaziError(1012, '${e.message}');
      }
    }
    return values;
  }

  void finish() {
    if (_pos != _buf.length) {
      throw const VaziError(1012, 'trailing bytes in message payload');
    }
  }
}

/// VZP/1 client: one connection = one pinned session (revision +
/// lease + transaction). Requests are serialised. Plain TCP by
/// default; TLS with certificate verification via
/// [ConnectOptions.tlsCaPath].
class VaziClient {
  static const int _protocolVersion = 1;
  static const int _hello = 1;
  static const int _auth = 2;
  static const int _query = 3;
  static const int _prepare = 4;
  static const int _execute = 5;
  static const int _begin = 6;
  static const int _commit = 7;
  static const int _rollback = 8;
  static const int _ping = 9;
  static const int _bye = 10;
  static const int _closePrepared = 11;
  static const int _helloOk = 101;
  static const int _authOk = 102;
  static const int _resultBegin = 103;
  static const int _rowBatch = 104;
  static const int _resultEnd = 105;
  static const int _prepared = 106;
  static const int _okMsg = 107;
  static const int _pong = 108;
  static const int _error = 109;

  final Socket _socket;
  final StreamIterator<Uint8List> _incoming;
  final List<int> _buffer = [];
  final Duration _readTimeout;
  int _maxFrame;
  bool _closed = false;
  Future<void> _queue = Future.value();

  String? database;
  String? serverName;
  String? serverVersion;
  int negotiatedVersion = 0;
  int? activeRevision;
  String? username;
  String? role;
  int? pinnedRevision;
  int? leaseId;
  bool inTransaction = false;

  VaziClient._(this._socket, this._maxFrame, this._readTimeout)
      : _incoming = StreamIterator(_socket);

  // CRC-32 (IEEE), table-driven — same checksum as the Rust core.
  static final List<int> _crcTable = List.generate(256, (i) {
    var c = i;
    for (var k = 0; k < 8; k++) {
      c = (c & 1) != 0 ? 0xedb88320 ^ (c >> 1) : c >> 1;
    }
    return c;
  });

  static int crc32(List<int> data) {
    var crc = 0xffffffff;
    for (final byte in data) {
      crc = _crcTable[(crc ^ byte) & 0xff] ^ (crc >> 8);
    }
    return (crc ^ 0xffffffff) & 0xffffffff;
  }

  static Uint8List encodeFrame(int msgType, Uint8List payload) {
    final frame = BytesBuilder();
    frame.add(ascii.encode('EVP1'));
    frame.addByte(_protocolVersion);
    frame.addByte(msgType);
    frame.addByte(0);
    frame.addByte(0);
    final length = ByteData(4)..setUint32(0, payload.length, Endian.big);
    frame.add(length.buffer.asUint8List());
    frame.add(payload);
    final body = frame.toBytes();
    final crc = ByteData(4)..setUint32(0, crc32(body), Endian.big);
    frame.add(crc.buffer.asUint8List());
    return frame.toBytes();
  }

  static String? _roleName(int code) {
    switch (code) {
      case 1:
        return 'admin';
      case 2:
        return 'readwrite';
      case 3:
        return 'readonly';
      default:
        return null;
    }
  }

  /// Open the transport: plain TCP, or TLS verified against the CA
  /// bundle PEM at [ConnectOptions.tlsCaPath] (or the pinned
  /// self-signed cert itself) and the server name
  /// ([ConnectOptions.tlsServerName], default host). Verification
  /// is always on; the handshake completes before returning.
  static Future<Socket> _openSocket(ConnectOptions options) async {
    if (options.tlsCaPath == null &&
        options.tlsServerName != null &&
        options.tlsServerName!.isNotEmpty) {
      // A server name alone must never silently mean plaintext.
      throw VaziError(1012,
          'tlsServerName is set but tlsCaPath is not: TLS needs a '
          'CA bundle (plain TCP is the default)');
    }
    final plain = await Socket.connect(
      options.host,
      options.port,
      timeout: options.timeout,
    );
    final caPath = options.tlsCaPath;
    if (caPath == null) {
      return plain;
    }
    try {
      final String bundle;
      try {
        bundle = await File(caPath).readAsString();
      } catch (e) {
        throw VaziError(1012, 'cannot read TLS CA bundle $caPath: $e');
      }
      if (!bundle.contains('-----BEGIN CERTIFICATE-----')) {
        throw VaziError(
            1012, 'no CERTIFICATE block in TLS CA bundle $caPath');
      }
      // withTrustedRoots: false (the default) so only the supplied
      // bundle is trusted, matching the other SDKs.
      final context = SecurityContext()
        ..setTrustedCertificates(caPath);
      final serverName =
          (options.tlsServerName?.isNotEmpty ?? false)
              ? options.tlsServerName!
              : options.host;
      try {
        return await SecureSocket.secure(
          plain,
          host: serverName,
          context: context,
        ).timeout(options.timeout);
      } catch (e) {
        throw VaziError(1012,
            'TLS handshake/verification failed for $serverName: $e');
      }
    } catch (e) {
      plain.destroy();
      if (e is VaziError) rethrow;
      throw VaziError(1012, 'TLS setup failed: $e');
    }
  }

  static Future<VaziClient> connect(ConnectOptions options) async {
    final socket = await _openSocket(options);
    final client = VaziClient._(
        socket, options.maxFrame, options.readTimeout ?? options.timeout);
    try {
      final hello = _Writer()
          .u16(1)
          .u16(1)
          .string(options.database ?? '')
          .optU64(options.schemaRevision)
          .string(options.clientName)
          .string(options.clientVersion)
          .boolean(options.allowRetired)
          .build();
      final reader = _Reader(await client._request(_hello, hello, _helloOk));
      client.negotiatedVersion = reader.u16();
      client.serverName = reader.string();
      client.serverVersion = reader.string();
      client.database = reader.string();
      client.activeRevision = reader.optU64();
      final authRequired = reader.boolean();
      final serverMax = reader.u32();
      if (serverMax < client._maxFrame) {
        client._maxFrame = serverMax;
      }
      final pinned = reader.optU64();
      final lease = reader.optU64();
      final roleCode = reader.u8();
      reader.finish();
      if (authRequired) {
        if (options.username == null) {
          throw const VaziError(
              1010, 'server requires AUTH but no username was given');
        }
        final auth = _Writer()
            .string(options.username!)
            .string(options.password ?? '')
            .build();
        final authReader =
            _Reader(await client._request(_auth, auth, _authOk));
        client.username = authReader.string();
        client.role = _roleName(authReader.u8());
        client.pinnedRevision = authReader.optU64();
        client.leaseId = authReader.optU64();
        authReader.finish();
      } else {
        client.username = 'anonymous';
        client.role = _roleName(roleCode);
        client.pinnedRevision = pinned;
        client.leaseId = lease;
      }
      return client;
    } catch (_) {
      socket.destroy();
      rethrow;
    }
  }

  Future<Uint8List> _readExact(int count) async {
    while (_buffer.length < count) {
      final bool hasNext;
      try {
        hasNext = await _incoming.moveNext();
      } on SocketException catch (e) {
        throw VaziError(1012, 'connection closed by server: $e');
      }
      if (!hasNext) {
        throw const VaziError(1012, 'connection closed by server');
      }
      _buffer.addAll(_incoming.current);
    }
    final slice = Uint8List.fromList(_buffer.sublist(0, count));
    _buffer.removeRange(0, count);
    return slice;
  }

  Future<(int, Uint8List)> _readFrame() async {
    final header = await _readExact(12);
    if (ascii.decode(header.sublist(0, 4)) != 'EVP1') {
      throw const VaziError(1012, 'bad frame magic (not VZP/1)');
    }
    if (header[4] != _protocolVersion) {
      throw VaziError(
          1004, 'unsupported VZP frame version ${header[4]}');
    }
    final length =
        ByteData.sublistView(header, 8, 12).getUint32(0, Endian.big);
    if (length > _maxFrame) {
      throw VaziError(
          1012, 'frame payload $length exceeds max_frame $_maxFrame');
    }
    final payload = await _readExact(length);
    final expectedCrc =
        ByteData.sublistView(await _readExact(4)).getUint32(0, Endian.big);
    if (crc32([...header, ...payload]) != expectedCrc) {
      throw const VaziError(1012, 'frame CRC32 mismatch');
    }
    return (header[5], payload);
  }

  static VaziError _decodeError(Uint8List payload) {
    final reader = _Reader(payload);
    return VaziError(reader.u32(), reader.string());
  }

  Future<Uint8List> _expect(int type) async {
    final (msgType, payload) = await _readFrame();
    if (msgType == _error) {
      throw _decodeError(payload);
    }
    if (msgType != type) {
      throw VaziError(1012, 'unexpected message type $msgType');
    }
    return payload;
  }

  void _send(int msgType, Uint8List payload) {
    if (_closed) {
      throw const VaziError(1012, 'client is closed');
    }
    _socket.add(encodeFrame(msgType, payload));
  }

  /// Apply the total read deadline to one request/response
  /// exchange. A trickling or silent server hits it; on expiry
  /// the socket is destroyed so no late frame can be mistaken
  /// for the next response.
  Future<T> _withReadTimeout<T>(Future<T> future) {
    if (_readTimeout <= Duration.zero) {
      return future;
    }
    return future.timeout(_readTimeout, onTimeout: () {
      _closed = true;
      _socket.destroy();
      throw VaziError(
          1012, 'read timed out after $_readTimeout; connection destroyed');
    });
  }

  Future<Uint8List> _request(
      int msgType, Uint8List payload, int expected) async {
    _send(msgType, payload);
    return _withReadTimeout(_expect(expected));
  }

  Future<QueryResult> _readResult() async {
    final reader = _Reader(await _expect(_resultBegin));
    final columnCount = reader.u32();
    final columns = <String>[];
    for (var i = 0; i < columnCount; i++) {
      columns.add(reader.string());
    }
    reader.finish();
    final rows = <List<Object?>>[];
    while (true) {
      final (msgType, payload) = await _readFrame();
      if (msgType == _error) {
        throw _decodeError(payload);
      }
      final frameReader = _Reader(payload);
      if (msgType == _rowBatch) {
        final count = frameReader.u32();
        for (var i = 0; i < count; i++) {
          rows.add(frameReader.values());
        }
        frameReader.finish();
      } else if (msgType == _resultEnd) {
        final rowsAffected = frameReader.u64();
        final message = frameReader.string();
        final totalRows = frameReader.u64();
        final pinned = frameReader.optU64();
        frameReader.finish();
        if (totalRows != rows.length) {
          throw VaziError(
            1012,
            'result row count mismatch: streamed ${rows.length}, '
            'RESULT_END says $totalRows',
          );
        }
        if (pinned != null) {
          pinnedRevision = pinned;
        }
        return QueryResult(columns, rows, rowsAffected, message, pinned);
      } else {
        throw VaziError(
            1012, 'unexpected message type $msgType in result stream');
      }
    }
  }

  Future<void> _ok(int msgType, Uint8List payload) async {
    final reader = _Reader(await _request(msgType, payload, _okMsg));
    reader.string();
    reader.u64();
    final pinned = reader.optU64();
    inTransaction = reader.boolean();
    reader.finish();
    if (pinned != null) {
      pinnedRevision = pinned;
    }
  }

  /// Serialise requests: one in flight per connection.
  Future<T> _serialized<T>(Future<T> Function() operation) {
    final result = _queue.then((_) => operation());
    _queue = result.then((_) {}, onError: (_) {});
    return result;
  }

  /// Run SQL with typed parameters (? / $1 placeholders).
  Future<QueryResult> query(String sql,
      [List<Object?> params = const []]) {
    return _serialized(() async {
      _send(_query, _Writer().string(sql).values(params).build());
      return _withReadTimeout(_readResult());
    });
  }

  Future<PreparedStatement> prepare(String sql) {
    return _serialized(() async {
      final reader = _Reader(
          await _request(_prepare, _Writer().string(sql).build(), _prepared));
      final id = reader.u64();
      final count = reader.u32();
      reader.finish();
      return PreparedStatement._(this, id, count, sql);
    });
  }

  Future<void> begin([Isolation isolation = Isolation.defaultLevel]) {
    return _serialized(
        () => _ok(_begin, Uint8List.fromList([isolation.code])));
  }

  Future<void> commit() {
    return _serialized(() => _ok(_commit, Uint8List(0)));
  }

  Future<void> rollback() {
    return _serialized(() => _ok(_rollback, Uint8List(0)));
  }

  /// Run [body] in a transaction: commit on success, rollback on error.
  Future<T> transaction<T>(
    Future<T> Function(VaziClient tx) body, {
    Isolation isolation = Isolation.defaultLevel,
  }) async {
    await begin(isolation);
    T result;
    try {
      result = await body(this);
    } catch (_) {
      try {
        await rollback();
      } catch (_) {
        // original error wins
      }
      rethrow;
    }
    await commit();
    return result;
  }

  /// Heartbeat: renews the session lease server-side.
  Future<void> ping() {
    final nonce = DateTime.now().microsecondsSinceEpoch;
    return _serialized(() async {
      final reader = _Reader(
          await _request(_ping, _Writer().u64(nonce).build(), _pong));
      final echoed = reader.u64();
      final pinned = reader.optU64();
      final lease = reader.optU64();
      reader.finish();
      if (echoed != nonce) {
        throw const VaziError(1012, 'PONG nonce mismatch');
      }
      if (pinned != null) {
        pinnedRevision = pinned;
      }
      if (lease != null) {
        leaseId = lease;
      }
    });
  }

  Future<void> close() async {
    if (_closed) {
      return;
    }
    _closed = true;
    try {
      _socket.add(encodeFrame(_bye, Uint8List(0)));
      await _socket.flush();
      await _readFrame().timeout(const Duration(seconds: 1));
    } catch (_) {
      // best-effort BYE
    } finally {
      _socket.destroy();
    }
  }
}

class PreparedStatement {
  final VaziClient _client;
  final int id;
  final int paramCount;
  final String sql;

  PreparedStatement._(this._client, this.id, this.paramCount, this.sql);

  Future<QueryResult> execute([List<Object?> params = const []]) {
    return _client._serialized(() async {
      _client._send(
          VaziClient._execute, _Writer().u64(id).values(params).build());
      return _client._withReadTimeout(_client._readResult());
    });
  }

  Future<void> close() {
    return _client._serialized(
        () => _client._ok(VaziClient._closePrepared, _Writer().u64(id).build()));
  }
}
