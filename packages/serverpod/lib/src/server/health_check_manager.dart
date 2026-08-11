import 'dart:async';
import 'dart:io';

import 'package:serverpod/protocol.dart';
import 'package:serverpod/serverpod.dart';
import 'package:serverpod/src/server/health_check.dart';
import 'package:serverpod/src/server/serverpod.dart';
import 'package:serverpod/src/util/date_time_extension.dart';
import 'package:serverpod_shared/serverpod_shared.dart';
import 'package:system_resources_2/system_resources_2.dart';

const _maximumHealthCheckSchedulingSafetyMargin = Duration(seconds: 1);
const _healthCheckConflictReportInterval = Duration(hours: 1);

/// Persists a health check result while preserving one row per health bucket.
///
/// This is public only so Serverpod's integration tests can verify conflict
/// handling. It is not exported from the package's public API.
Future<({int skippedConnectionInfos, int skippedMetrics})>
persistHealthCheckResult(
  Session session,
  ServerHealthResult result,
) async {
  var insertedMetricCount = 0;
  if (result.metrics.isNotEmpty) {
    final insertedMetrics = await ServerHealthMetric.db.insert(
      session,
      result.metrics,
      ignoreConflicts: true,
    );
    insertedMetricCount = insertedMetrics.length;
  }

  var insertedConnectionInfoCount = 0;
  if (result.connectionInfos.isNotEmpty) {
    final insertedConnectionInfos = await ServerHealthConnectionInfo.db.insert(
      session,
      result.connectionInfos,
      ignoreConflicts: true,
    );
    insertedConnectionInfoCount = insertedConnectionInfos.length;
  }

  return (
    skippedConnectionInfos:
        result.connectionInfos.length - insertedConnectionInfoCount,
    skippedMetrics: result.metrics.length - insertedMetricCount,
  );
}

/// Returns the delay to the next health check interval.
///
/// Scheduling just after the wall-clock boundary prevents a timer that wakes
/// fractionally early from reusing the previous interval's truncated timestamp.
/// This is public only so the calculation can be unit tested.
Duration timeUntilNextHealthCheck({
  required DateTime now,
  required Duration interval,
}) {
  final utcNow = now.toUtc();
  final proportionalSafetyMargin = Duration(
    microseconds: interval.inMicroseconds ~/ 10,
  );
  final safetyMargin =
      proportionalSafetyMargin.compareTo(
            _maximumHealthCheckSchedulingSafetyMargin,
          ) <
          0
      ? proportionalSafetyMargin
      : _maximumHealthCheckSchedulingSafetyMargin;
  return utcNow
      .truncateTo(interval)
      .add(interval)
      .add(safetyMargin)
      .difference(utcNow);
}

/// Performs health checks on the server once a minute, typically this class
/// is managed internally by Serverpod. Writes results to the database.
/// The [HealthCheckManager] is also responsible for periodically read and update
/// the server configuration.
class HealthCheckManager {
  final Serverpod _pod;

  /// Called when health checks have been completed, if the server is
  /// running in [ServerpodRole.maintenance] mode.
  final void Function() onCompleted;

  /// The interval between health checks.
  final Duration interval;

  bool _running = false;
  Timer? _timer;
  Completer<void>? _pendingHealthCheck;

  DateTime? _lastHealthCheckTime;
  DateTime? _lastHealthCheckConflictReportTime;
  int _unreportedSkippedConnectionInfos = 0;
  int _unreportedSkippedMetrics = 0;

  /// Creates a new [HealthCheckManager].
  HealthCheckManager(
    this._pod,
    this.onCompleted, {
    this.interval = const Duration(minutes: 1),
  }) {
    if (interval < const Duration(seconds: 1)) {
      throw ArgumentError('Interval must be at least 1 second.');
    } else if (interval < const Duration(minutes: 1)) {
      stderr.writeln(
        'WARNING: Using a health check interval less than 1 minute can cause '
        'excessive database activity and considerably reduce performance. '
        'It is recommended to use a minimum interval of 1 minute.',
      );
    } else if (interval > const Duration(minutes: 5)) {
      stderr.writeln(
        'WARNING: Using a health check interval greater than 5 minutes in '
        'servers with lower load can lead to the health check manager waking '
        'the database unnecessarily. The recommended interval is between 1 and '
        '5 minutes.',
      );
    }
  }

  /// Starts the health check manager.
  Future<void> start() async {
    _running = true;

    if (Platform.isWindows) {
      stderr.writeln(
        'WARNING: CPU and memory usage metrics are not supported on Windows.',
      );
      return;
    }

    try {
      await SystemResources.init();
    } catch (e, stackTrace) {
      stderr.writeln(
        'WARNING: CPU and memory usage metrics are not supported on this platform.',
      );
      stderr.writeln('Error: $e');
      stderr.writeln('Stack trace: $stackTrace');
    }

    _scheduleNextCheck();
  }

  /// Stops the health check manager.
  Future<void> stop() async {
    _running = false;
    _timer?.cancel();
    await _pendingHealthCheck?.future;
  }

  Future<void> _performHealthCheck() async {
    final completer = Completer<void>();
    _pendingHealthCheck = completer;

    try {
      await _innerPerformHealthCheck();
      completer.complete();
    } catch (e, stackTrace) {
      if (!(e is ExitException && e.exitCode == 0)) {
        _reportException(
          e,
          stackTrace,
          message: 'Error in health check',
        );
      }
      completer.completeError(e, stackTrace);
    }
  }

  /// Whether database operations should performed during health checks.
  ///
  /// If the database was idle since the last health check, we skip database
  /// operations to allow the database to sleep and reduce resource usage. In
  /// maintenance mode, always perform health checks regardless of activity.
  bool get _shouldPerformDatabaseOperations {
    if (_pod.config.role == ServerpodRole.maintenance) return true;

    final lastDatabaseOperationTime = _pod.lastDatabaseOperationTime;
    final lastHealthCheckTime = _lastHealthCheckTime;

    // No database operations have been performed yet after startup.
    if (lastDatabaseOperationTime == null) return false;

    // First health check after the first database operation.
    if (lastHealthCheckTime == null) return true;

    // Database operations have been performed since the last health check.
    return lastDatabaseOperationTime.compareTo(lastHealthCheckTime) > 0;
  }

  Future<void> _innerPerformHealthCheck() async {
    if (_pod.config.role == ServerpodRole.maintenance) {
      stdout.writeln('Performing health checks.');
    }

    var session = _pod.internalSession;
    var numHealthChecks = 0;

    if (_shouldPerformDatabaseOperations) {
      try {
        var result = await performHealthChecks(_pod, granularity: interval);
        numHealthChecks = result.metrics.length;

        final persistenceResult = await persistHealthCheckResult(
          session,
          result,
        );
        _reportHealthCheckConflicts(persistenceResult);
      } catch (e, stackTrace) {
        _reportException(
          e,
          stackTrace,
          message: 'Failed to perform or persist health checks',
        );
      }

      await _pod.reloadRuntimeSettings();

      await _cleanUpClosedSessions();

      await _optimizeHealthCheckData(numHealthChecks);
    }

    // NOTE: Updating the last health check time must be done after all database
    // operations have been performed. Otherwise, the health check manager will
    // always perform health checks, even if the server is idle.
    _lastHealthCheckTime = DateTime.now().toUtc();

    // If we are running in maintenance mode, we don't want to schedule the next
    // health check, as it should only be run once.
    if (_pod.config.role == ServerpodRole.monolith) {
      _scheduleNextCheck();
    } else if (_pod.config.role == ServerpodRole.maintenance) {
      onCompleted();
    }
  }

  void _scheduleNextCheck() {
    _timer?.cancel();
    if (!_running) {
      return;
    }
    _timer = Timer(_timeUntilNextInterval(), _performHealthCheck);
  }

  void _reportHealthCheckConflicts(
    ({int skippedConnectionInfos, int skippedMetrics}) result,
  ) {
    if (result.skippedConnectionInfos == 0 && result.skippedMetrics == 0) {
      return;
    }

    _unreportedSkippedConnectionInfos += result.skippedConnectionInfos;
    _unreportedSkippedMetrics += result.skippedMetrics;

    final now = DateTime.now().toUtc();
    final lastReportTime = _lastHealthCheckConflictReportTime;
    if (lastReportTime != null &&
        !now.isBefore(lastReportTime) &&
        now.difference(lastReportTime) < _healthCheckConflictReportInterval) {
      return;
    }

    final skippedConnectionInfos = _unreportedSkippedConnectionInfos;
    final skippedMetrics = _unreportedSkippedMetrics;
    _unreportedSkippedConnectionInfos = 0;
    _unreportedSkippedMetrics = 0;
    _lastHealthCheckConflictReportTime = now;

    _reportException(
      StateError(
        'Ignored conflicting health check rows for server ${_pod.serverId}: '
        '$skippedMetrics metrics and $skippedConnectionInfos connection infos.',
      ),
      StackTrace.current,
      message: 'Conflicting health check rows were ignored',
    );
  }

  Future<void> _cleanUpClosedSessions() async {
    var session = _pod.internalSession;

    try {
      var encoder = ValueEncoder.instance;

      var now = encoder.convert(DateTime.now().toUtc());
      var threeMinutesAgo = encoder.convert(
        DateTime.now().subtract(const Duration(minutes: 3)).toUtc(),
      );
      var serverStartTime = encoder.convert(_pod.startedTime);
      var serverId = encoder.convert(_pod.serverId);

      // Touch all sessions that have been opened by this server.
      var touchQuery =
          'UPDATE serverpod_session_log SET touched = $now WHERE "serverId" = $serverId AND "isOpen" = TRUE AND "time" > $serverStartTime';
      await session.db.unsafeQuery(touchQuery);

      // Close sessions that haven't been touched in 3 minutes.
      var closeQuery =
          'UPDATE serverpod_session_log SET "isOpen" = FALSE WHERE "isOpen" = TRUE AND "touched" < $threeMinutesAgo';
      await session.db.unsafeQuery(closeQuery);
    } catch (e, stackTrace) {
      _reportException(
        e,
        stackTrace,
        message: 'Failed to cleanup closed sessions',
      );
    }
  }

  Future<void> _optimizeHealthCheckData(int numHealthChecks) async {
    var session = _pod.internalSession;
    try {
      // Optimize connection info entries.
      var didOptimizeMinutes = await _optimizeConnectionInfoEntries(
        session,
        1,
        const Duration(hours: 48),
      );
      if (!didOptimizeMinutes) {
        // All minutes are packed into hours, we can safely pack hours into days.
        await _optimizeConnectionInfoEntries(
          session,
          60,
          const Duration(days: 31),
        );
      }

      // Optimize health checks.
      didOptimizeMinutes = await _optimizeHealthCheckEntries(
        session,
        1,
        const Duration(hours: 48),
        numHealthChecks,
      );
      if (!didOptimizeMinutes) {
        // All minutes are packed into hours, we can safely pack hours into days.
        await _optimizeHealthCheckEntries(
          session,
          60,
          const Duration(days: 31),
          numHealthChecks,
        );
      }
    } catch (e, stackTrace) {
      _reportException(
        e,
        stackTrace,
        message: 'Failed to optimize health check data',
      );
    }
  }

  Future<bool> _optimizeConnectionInfoEntries(
    Session session,
    int srcGranularity,
    Duration preserveDelay,
  ) async {
    var now = DateTime.now().toUtc();
    var startTime = DateTime.utc(
      now.year,
      now.month,
      now.day,
      srcGranularity == 1 ? now.hour : 0,
    ).subtract(preserveDelay);

    // Select entries from a past hour or day.
    var entries = await ServerHealthConnectionInfo.db.find(
      session,
      where: (t) =>
          (t.timestamp < startTime) &
          t.granularity.equals(srcGranularity) &
          t.serverId.equals(_pod.serverId),
      orderBy: (t) => t.timestamp,
      orderDescending: true,
      limit: srcGranularity == 1 ? 61 : 25,
    );

    if (entries.isEmpty) {
      // There is nothing here to optimize.
      return false;
    }
    var firstEntryTime = srcGranularity == 1
        ? entries.first.timestamp.asHour
        : entries.first.timestamp.asDay;

    // There is stuff to optimize.
    int maxActive = 0;
    int maxIdle = 0;
    int maxClosing = 0;

    for (var entry in entries) {
      if ((srcGranularity == 1 && firstEntryTime.isSameHour(entry.timestamp)) ||
          (srcGranularity == 60 && firstEntryTime.isSameDay(entry.timestamp))) {
        if (entry.active > maxActive) maxActive = entry.active;
        if (entry.idle > maxIdle) maxIdle = entry.idle;
        if (entry.closing > maxClosing) maxClosing = entry.closing;
      }
    }

    // Write new, compressed entry.
    var hourlyInfo = ServerHealthConnectionInfo(
      serverId: _pod.serverId,
      timestamp: firstEntryTime,
      active: maxActive,
      closing: maxClosing,
      idle: maxIdle,
      granularity: srcGranularity == 1 ? 60 : 60 * 24,
    );
    try {
      await ServerHealthConnectionInfo.db.insertRow(session, hourlyInfo);
    } catch (e) {
      // Ignore failed inserts.
    }

    // Remove old entries.
    await ServerHealthConnectionInfo.db.deleteWhere(
      session,
      where: (t) =>
          (t.timestamp >= firstEntryTime) &
          (t.timestamp <
              firstEntryTime.add(
                srcGranularity == 1
                    ? const Duration(hours: 1)
                    : const Duration(days: 1),
              )) &
          t.granularity.equals(srcGranularity) &
          t.serverId.equals(_pod.serverId),
    );

    // All done.
    return true;
  }

  Future<bool> _optimizeHealthCheckEntries(
    Session session,
    int srcGranularity,
    Duration preserveDelay,
    int numHealthChecks,
  ) async {
    if (numHealthChecks == 0) {
      return false;
    }

    var now = DateTime.now().toUtc();
    var startTime = DateTime.utc(
      now.year,
      now.month,
      now.day,
      srcGranularity == 1 ? now.hour : 0,
    ).subtract(preserveDelay);

    // Select entries from a past hour or day.
    var entries = await ServerHealthMetric.db.find(
      session,
      where: (t) =>
          (t.timestamp < startTime) &
          t.granularity.equals(srcGranularity) &
          t.serverId.equals(_pod.serverId),
      orderBy: (t) => t.timestamp,
      orderDescending: true,
      limit: (srcGranularity == 1 ? 61 : 25) * numHealthChecks,
    );

    if (entries.isEmpty) {
      // There is nothing here to optimize.
      return false;
    }

    // There is stuff to optimize.
    var firstEntryTime = srcGranularity == 1
        ? entries.first.timestamp.asHour
        : entries.first.timestamp.asDay;

    // Sort entries by their name/type.
    var entryMap = <String, List<ServerHealthMetric>>{};
    for (var entry in entries) {
      if (entryMap.containsKey(entry.name)) {
        entryMap[entry.name]!.add(entry);
      } else {
        entryMap[entry.name] = [entry];
      }
    }

    for (var entryName in entryMap.keys) {
      var numEntries = 0;
      var totalValue = 0.0;
      var hasFail = false;

      for (var entry in entryMap[entryName]!) {
        if ((srcGranularity == 1 &&
                firstEntryTime.isSameHour(entry.timestamp)) ||
            (srcGranularity == 60 &&
                firstEntryTime.isSameDay(entry.timestamp))) {
          if (!entry.isHealthy) hasFail = true;
          totalValue += entry.value;
        }
        numEntries++;
      }

      // Write new, compressed entry.
      var compressedEntry = ServerHealthMetric(
        serverId: _pod.serverId,
        name: entryName,
        timestamp: firstEntryTime,
        value: totalValue / numEntries,
        isHealthy: !hasFail,
        granularity: srcGranularity == 1 ? 60 : 60 * 24,
      );
      try {
        await ServerHealthMetric.db.insertRow(session, compressedEntry);
      } catch (e) {
        // Ignore failed inserts.
      }
    }

    // Remove old entries.
    await ServerHealthMetric.db.deleteWhere(
      session,
      where: (t) =>
          (t.timestamp >= firstEntryTime) &
          (t.timestamp <
              firstEntryTime.add(
                srcGranularity == 1
                    ? const Duration(hours: 1)
                    : const Duration(days: 1),
              )) &
          t.granularity.equals(srcGranularity) &
          t.serverId.equals(_pod.serverId),
    );

    return true;
  }

  void _reportException(
    Object e,
    StackTrace stackTrace, {
    String? message,
  }) {
    var now = DateTime.now().toUtc();
    if (message != null) {
      stderr.writeln('$now ERROR: $message');
    }
    stderr.writeln('$now ERROR: $e');
    stderr.writeln('$stackTrace');

    _pod.internalSubmitEvent(
      ExceptionEvent(e, stackTrace, message: message),
      space: OriginSpace.framework,
      context: DiagnosticEventContext(
        serverId: _pod.serverId,
        serverRunMode: _pod.config.role.name,
        serverName: '',
      ),
    );
  }

  Duration _timeUntilNextInterval() {
    return timeUntilNextHealthCheck(
      now: DateTime.now(),
      interval: interval,
    );
  }
}
