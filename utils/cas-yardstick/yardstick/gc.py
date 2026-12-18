"""GC rounds that overlap a measured window, read from `system.cas_gc_log`."""
import json

# event_time_microseconds is DateTime64(6); comparing it with an integer overflows the decimal.
_SQL = ('SELECT gc_round_attempt_id AS round_attempt_id, toUnixTimestamp64Micro(min(event_time_microseconds)) AS t0, '
        'toUnixTimestamp64Micro(max(event_time_microseconds)) AS t1, '
        "anyIf(toString(status), event_type = 'RoundFinish') AS status, "
        "sumIf(blobs_deleted, event_type = 'RoundFinish') AS blobs_deleted, "
        "sumIf(manifests_deleted, event_type = 'RoundFinish') AS manifests_deleted, "
        "sumIf(duration_microseconds, event_type = 'RoundFinish') AS duration_microseconds, "
        "countIf(event_type = 'RoundFinish') AS finished "
        # A round without its RoundFinish row is still running, so its last event does not bound it. A stop does not
        # log the RoundFinish of a round it cuts, so only rounds this process started can still be running.
        'FROM system.cas_gc_log GROUP BY gc_round_attempt_id '
        'HAVING ((finished = 0 AND t0 >= {process_start_us}) OR t1 >= {t_start_us}) AND t0 <= {t_end_us} '
        'ORDER BY t0 FORMAT JSONEachRow')


# Binaries up to 26.8.39 log rounds as Start/Finish with `outcome`; read them through the same names.
_LEGACY_SQL = ('SELECT round_id AS round_attempt_id, toUnixTimestamp64Micro(min(event_time_microseconds)) AS t0, '
               'toUnixTimestamp64Micro(max(event_time_microseconds)) AS t1, '
               "anyIf(toString(outcome), event_type = 'Finish') AS status, "
               "sumIf(objects_deleted, event_type = 'Finish') AS blobs_deleted, "
               "sumIf(manifests_deleted, event_type = 'Finish') AS manifests_deleted, "
               "sumIf(duration_ms * 1000, event_type = 'Finish') AS duration_microseconds, "
               "countIf(event_type = 'Finish') AS finished "
               'FROM system.cas_gc_log GROUP BY round_id '
               'HAVING ((finished = 0 AND t0 >= {process_start_us}) OR t1 >= {t_start_us}) AND t0 <= {t_end_us} '
               'ORDER BY t0 FORMAT JSONEachRow')
_LEGACY_STATUS = {'Success': 'Ok', 'NotALeader': 'Skipped'}


def _legacy(client) -> bool:
    return client.query("SELECT count() FROM system.columns WHERE database = 'system' AND table = 'cas_gc_log' "
                        "AND name = 'status'").strip() == '0'


def collect(client, t_start_us: int, t_end_us: int, process_start_us: int) -> list[dict]:
    """Rounds overlapping [t_start_us, t_end_us] (microseconds since epoch), oldest first.
    `process_start_us` is taken before the current server process was launched."""
    client.query('SYSTEM FLUSH LOGS')
    text = client.query((_LEGACY_SQL if _legacy(client) else _SQL).format(t_start_us=int(t_start_us), t_end_us=int(t_end_us),
                                    process_start_us=int(process_start_us)))
    rounds = []
    for line in text.splitlines():
        r = json.loads(line)
        rounds.append(dict(
            round_attempt_id=r['round_attempt_id'],
            started_in_window=int(r['t0']) >= t_start_us,
            finished_in_window=int(r['finished']) > 0 and int(r['t1']) <= t_end_us,
            status=_LEGACY_STATUS.get(r['status'], r['status']),
            blobs_deleted=r['blobs_deleted'],
            manifests_deleted=r['manifests_deleted'],
            duration_microseconds=r['duration_microseconds']))
    return rounds


DISK = 'cas'  # the CAS disk's name under both `cas` and `cas_cached`
MAX_DRAIN_ROUNDS = 8
_IDLE_ROUNDS_TO_STOP = 2
_WORK_COLUMNS = ('blobs_condemned', 'blob_deletes_answered', 'manifests_deleted', 'blobs_deleted')
_LAST_MANUAL_SQL = ('SELECT toString(status) AS status, blobs_newly_condemned AS blobs_condemned, blob_deletes_answered, manifests_deleted, blobs_deleted FROM system.cas_gc_log '
                    "WHERE event_type = 'RoundFinish' AND trigger = 'Manual' "
                    'ORDER BY event_time_microseconds DESC LIMIT 1 FORMAT JSONEachRow')

_LEGACY_LAST_MANUAL_SQL = ('SELECT toString(outcome) AS status, entries_condemned AS blobs_condemned, '
                           'entries_bodies_deleted AS blob_deletes_answered, manifests_deleted, '
                           'objects_deleted AS blobs_deleted FROM system.cas_gc_log '
                           "WHERE event_type = 'Finish' AND trigger = 'Manual' "
                           'ORDER BY event_time_microseconds DESC LIMIT 1 FORMAT JSONEachRow')


def pause(client, disk: str = DISK) -> None:
    """Stop the background scheduler; synchronous, so a round in flight ends first."""
    client.query(f'SYSTEM CAS GC STOP {disk}')


def resume(client, disk: str = DISK) -> None:
    client.query(f'SYSTEM CAS GC START {disk}')


def _run_round(client, disk: str) -> dict:
    client.query(f'SYSTEM CAS GC RUN {disk}')
    client.query('SYSTEM FLUSH LOGS')
    text = client.query(_LEGACY_LAST_MANUAL_SQL if _legacy(client) else _LAST_MANUAL_SQL).strip()
    if not text:
        raise RuntimeError(f'SYSTEM CAS GC RUN {disk} left no Manual round finish row in system.cas_gc_log')
    row = json.loads(text)
    row['status'] = _LEGACY_STATUS.get(row['status'], row['status'])
    return row


def drain(client, disk: str = DISK) -> int:
    """Run manual GC rounds until it has nothing more to do; returns the number of rounds run.
    Stops at the first `Deferred` or `Skipped` (another server leads), after two consecutive `Ok` rounds that did no work,
    or after MAX_DRAIN_ROUNDS."""
    idle = 0
    for n in range(1, MAX_DRAIN_ROUNDS + 1):
        last = _run_round(client, disk)
        if last['status'] in ('Deferred', 'Skipped', 'TooFewChanges', 'NotLeader'):
            return n
        no_work = last['status'] == 'Ok' and not any(int(last[c]) for c in _WORK_COLUMNS)
        idle = idle + 1 if no_work else 0
        if idle >= _IDLE_ROUNDS_TO_STOP:
            return n
    return MAX_DRAIN_ROUNDS
