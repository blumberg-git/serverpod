@TestOn('vm')
library;

import 'dart:async';
import 'dart:io';

import 'package:serverpod_client/serverpod_client.dart';
import 'package:serverpod_client/src/serverpod_client_io.dart';
import 'package:test/test.dart';

import 'test_utils/test_serverpod_client.dart';

void main() {
  // A raw socket lets the fixture interrupt a body after a valid HTTP 200.
  Future<String> request(String body, {bool stall = false}) async {
    final server = await ServerSocket.bind(InternetAddress.loopbackIPv4, 0);
    addTearDown(server.close);
    server.listen((socket) {
      addTearDown(socket.destroy);
      var sent = false;
      socket.listen((_) {
        if (sent) return;
        sent = true;
        socket.write(
          'HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\n$body',
        );
        if (!stall) unawaited(socket.close());
      });
    });
    final delegate = ServerpodClientRequestDelegateImpl(
      connectionTimeout: const Duration(seconds: 1),
      serializationManager: TestSerializationManager(),
    );
    addTearDown(delegate.close);
    return delegate.serverRequest<String>(
      Uri.http('127.0.0.1:${server.port}', '/test'),
      body: '{}',
    );
  }

  test('returns a complete response body', () async {
    expect(await request('true'), 'true');
  });

  test('reports a truncated body once as a network failure', () async {
    await expectLater(
      request('tr'),
      throwsA(
        isA<ServerpodClientException>().having(
          (e) => e.statusCode,
          'statusCode',
          -1,
        ),
      ),
    );
  });

  test('times out a stalled body after headers have arrived', () async {
    await expectLater(
      request('tr', stall: true),
      throwsA(isA<TimeoutException>()),
    );
  }, timeout: const Timeout(Duration(seconds: 8)));
}
