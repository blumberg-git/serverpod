import 'package:serverpod/src/server/health_check_manager.dart';
import 'package:test/test.dart';

void main() {
  group('timeUntilNextHealthCheck', () {
    test('adds a safety margin after an exact interval boundary', () {
      final now = DateTime.utc(2026, 8, 11, 12, 34);

      final delay = timeUntilNextHealthCheck(
        now: now,
        interval: const Duration(minutes: 1),
      );

      expect(delay, const Duration(seconds: 61));
    });

    test('does not schedule inside the previous minute near a boundary', () {
      final now = DateTime.utc(2026, 8, 11, 12, 34, 59, 500);

      final delay = timeUntilNextHealthCheck(
        now: now,
        interval: const Duration(minutes: 1),
      );

      expect(delay, const Duration(milliseconds: 1500));
    });

    test('uses the same safety margin for longer intervals', () {
      final now = DateTime.utc(2026, 8, 11, 12, 34, 30);

      final delay = timeUntilNextHealthCheck(
        now: now,
        interval: const Duration(minutes: 5),
      );

      expect(delay, const Duration(seconds: 31));
    });

    test('keeps the safety margin below a one-second interval', () {
      final now = DateTime.utc(2026, 8, 11, 12, 34);

      final delay = timeUntilNextHealthCheck(
        now: now,
        interval: const Duration(seconds: 1),
      );

      expect(delay, const Duration(milliseconds: 1100));
    });
  });
}
