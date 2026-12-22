// TLS tests: a fake VZP server behind a real TLS listener with a
// self-signed certificate shaped like the server's generated dev
// cert (CA:FALSE, SAN localhost/127.0.0.1; test-only key, valid to
// 2036). The client must accept it only when pinned via tlsCaPath,
// and reject a wrong CA, a wrong server name, and plaintext.

import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:vazi/vazi.dart';
import 'package:test/test.dart';

const _serverCert = '''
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
''';
const _serverKey = '''
-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgj5RUXN0x9Oi8Nis5
ASvpQAWwIQvFB4R9A527/Y2WKGShRANCAAR39jU46DYUYd30BjOmc2dJUc83TMf8
5faJChVQIeBRszoB7tf1nK5Mn21yOmN1V2HQS8VXbN/JHcllWgSLwEQx
-----END PRIVATE KEY-----
''';
const _wrongCert = '''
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
''';

Uint8List _helloOk() {
  final out = BytesBuilder();
  void u16(int v) => out.add([(v >> 8) & 0xff, v & 0xff]);
  void u32(int v) => out.add([
        (v >> 24) & 0xff, (v >> 16) & 0xff, (v >> 8) & 0xff, v & 0xff
      ]);
  void str(String s) {
    final bytes = utf8.encode(s);
    u32(bytes.length);
    out.add(bytes);
  }

  u16(1);
  str('vazi');
  str('0.1.0');
  str('default');
  out.addByte(0); // activeRevision: none
  out.addByte(0); // authRequired: false
  u32(160 * 1024 * 1024);
  out.addByte(0); // pinnedRevision: none
  out.addByte(0); // leaseId: none
  out.addByte(1); // role: admin
  return out.toBytes();
}

/// Fake VZP server (HELLO_OK/PONG/BYE_OK) behind TLS.
Future<SecureServerSocket> _startFakeTlsServer() async {
  final context = SecurityContext()
    ..useCertificateChainBytes(utf8.encode(_serverCert))
    ..usePrivateKeyBytes(utf8.encode(_serverKey));
  final server =
      await SecureServerSocket.bind('127.0.0.1', 0, context);
  server.listen((socket) {
    final buffer = <int>[];
    socket.listen((data) {
      buffer.addAll(data);
      while (buffer.length >= 12) {
        final length = ByteData.sublistView(
                Uint8List.fromList(buffer.sublist(8, 12)))
            .getUint32(0, Endian.big);
        if (buffer.length < 12 + length + 4) break;
        final type = buffer[5];
        final payload =
            Uint8List.fromList(buffer.sublist(12, 12 + length));
        buffer.removeRange(0, 12 + length + 4);
        switch (type) {
          case 1:
            socket.add(VaziClient.encodeFrame(101, _helloOk()));
          case 9:
            socket.add(VaziClient.encodeFrame(
                108,
                Uint8List.fromList(
                    [...payload.sublist(0, 8), 0, 0])));
          case 10:
            socket.add(
                VaziClient.encodeFrame(110, Uint8List(0)));
            socket.close();
          default:
            socket.destroy();
        }
      }
    }, onError: (_) {}, onDone: () {});
  }, onError: (_) {
    // Rejected handshakes (wrong CA/plaintext) land here; the
    // client side asserts the rejection.
  });
  return server;
}

void main() {
  late SecureServerSocket server;
  late Directory tempDir;

  setUp(() async {
    server = await _startFakeTlsServer();
    tempDir = await Directory.systemTemp.createTemp('vazi-dart-tls-');
  });

  tearDown(() async {
    await server.close();
    await tempDir.delete(recursive: true);
  });

  Future<String> writePem(String name, String pem) async {
    final file = File('${tempDir.path}/$name');
    await file.writeAsString(pem);
    return file.path;
  }

  ConnectOptions options(String? caPath) => ConnectOptions(
        host: 'localhost',
        port: server.port,
        timeout: const Duration(seconds: 5),
        tlsCaPath: caPath,
      );

  test('TLS pinned self-signed', () async {
    final caPath = await writePem('cert.pem', _serverCert);
    final client = await VaziClient.connect(options(caPath));
    await client.ping();
    await client.close();

    // IP host with explicit server-name override also verifies.
    final byIp = await VaziClient.connect(ConnectOptions(
      host: '127.0.0.1',
      port: server.port,
      timeout: const Duration(seconds: 5),
      tlsCaPath: caPath,
      tlsServerName: 'localhost',
    ));
    await byIp.ping();
    await byIp.close();
  });

  test('TLS rejects wrong CA, wrong name, plaintext', () async {
    final caPath = await writePem('cert.pem', _serverCert);
    final wrongCaPath = await writePem('wrong.pem', _wrongCert);

    await expectLater(VaziClient.connect(options(wrongCaPath)),
        throwsA(isA<VaziError>()));
    await expectLater(
        VaziClient.connect(ConnectOptions(
          host: 'localhost',
          port: server.port,
          timeout: const Duration(seconds: 5),
          tlsCaPath: caPath,
          tlsServerName: 'wrong.example',
        )),
        throwsA(isA<VaziError>()));
    await expectLater(VaziClient.connect(options(null)),
        throwsA(isA<VaziError>()));
    await expectLater(
        VaziClient.connect(options('${tempDir.path}/missing.pem')),
        throwsA(isA<VaziError>()));
    // A server name alone must never silently mean plaintext.
    await expectLater(
        VaziClient.connect(ConnectOptions(
          host: 'localhost',
          port: server.port,
          timeout: const Duration(seconds: 5),
          tlsServerName: 'localhost',
        )),
        throwsA(isA<VaziError>()));
    final garbage = await writePem('garbage.pem', 'not a pem');
    await expectLater(VaziClient.connect(options(garbage)),
        throwsA(isA<VaziError>()));
  });
}
