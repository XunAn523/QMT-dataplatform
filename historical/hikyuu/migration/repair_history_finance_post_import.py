"""Repair the reviewed post-import historyfinance drift via a new shadow table."""
import argparse
from collections import Counter
from contextlib import redirect_stdout
import hashlib
import io
import json
import os
import subprocess

from import_first_daily_batch import durable_json
from import_first_minute_day import MinuteDB
from import_official_history_finance_file import source_signature, target_signature
from probe_qmt_920680 import READER
import restore_official_history_finance as restore
from test_qmt_isolated import BASE


CONTROL = BASE / 'official_history_finance_repair_20261016'
SHADOW = 'historyfinance_repair_20261016'
FIRST_RESTORE_CONTROL = BASE / 'official_history_finance_restore_20261015'
EXPECTED_EXTRA = Counter({
    ('SH', '603083', 20171023, 20141231, 2336,
     'd9223d434c0306226606475459ab58ce98bd5ac1780801a0c835a4f7f719de52'): 1,
})
EXPECTED_MISSING = Counter({
    ('SH', '603083', 20171023, 20141231, 2336,
     '56122a7c9f6c3027710bb01795d5f3154a7b934a1b85aae331ae8c2b755d0cf1'): 1,
})


def configure_restore():
    restore.CONTROL = CONTROL
    restore.SHADOW = SHADOW


def original_restore_receipt():
    path = FIRST_RESTORE_CONTROL / 'switch.json'
    data = json.loads(path.read_text(encoding='utf-8'))
    if (data.get('status') != 'RESTORED_SQL_VERIFIED'
            or data.get('production_writes') is not True
            or not data.get('restored_uuid') or not data.get('backup_uuid')):
        raise ValueError('Original historyfinance restore receipt is incomplete')
    return data


def table_identities(db):
    names = (restore.PRODUCTION, 'historyfinance_restore_20261015', SHADOW)
    quoted = ','.join("'" + name + "'" for name in names)
    rows = db.rows("SELECT name,uuid FROM system.tables WHERE database='hku_base' "
                   "AND name IN (" + quoted + ") ORDER BY name")
    return {row['name']: row['uuid'] for row in rows}


def drift_digest(extra, missing):
    rows = []
    for direction, counter in (('extra', extra), ('missing', missing)):
        rows.extend([direction, *key, count] for key, count in counter.items())
    payload = json.dumps(sorted(rows), ensure_ascii=True,
                         separators=(',', ':')).encode('ascii')
    return hashlib.sha256(payload).hexdigest()


def validate_reviewed_drift(extra, missing):
    extra_rows, missing_rows = sum(extra.values()), sum(missing.values())
    if (extra_rows <= 0 or extra_rows != missing_rows
            or extra_rows > restore.EXPECTED_ROWS
            or any(extra[key] != count for key, count in EXPECTED_EXTRA.items())
            or any(missing[key] != count for key, count in EXPECTED_MISSING.items())):
        raise ValueError('Live historyfinance drift is inconsistent with reviewed import')
    return dict(extra_rows=extra_rows, missing_rows=missing_rows,
                affected_file_dates=len({key[3] for key in extra + missing}),
                drift_sha256=drift_digest(extra, missing))


def preflight(db, reports):
    restore.check_schema(db)
    restore.quiet_writers(db)
    receipt = original_restore_receipt()
    identities = table_identities(db)
    if (identities.get(restore.PRODUCTION) != receipt['restored_uuid']
            or identities.get('historyfinance_restore_20261015') != receipt['backup_uuid']
            or SHADOW in identities):
        raise ValueError('Historyfinance table identities differ from reviewed state')
    expected_groups = {}
    total = 0
    all_extra, all_missing = Counter(), Counter()
    for entry, pinned in reports:
        rows = restore.checked_source(entry, pinned)
        source = source_signature(rows, entry['file_date'])
        live = target_signature(db, entry['file_date'], restore.PRODUCTION)
        all_extra.update(live - source)
        all_missing.update(source - live)
        if rows:
            expected_groups[entry['file_date']] = len(rows)
        total += len(rows)
    if total != restore.EXPECTED_ROWS:
        raise ValueError('Pinned official source row total changed')
    if restore.target_groups(db, restore.PRODUCTION) != expected_groups:
        raise ValueError('Live file-date counts differ from pinned official source')
    drift = validate_reviewed_drift(all_extra, all_missing)
    fingerprint = restore.current_fingerprint(db)
    if fingerprint['rows'] != restore.EXPECTED_ROWS:
        raise ValueError('Live historyfinance total changed during repair preflight')
    result = dict(status='RESTORE_PREFLIGHT_VERIFIED_NO_WRITES',
                  production_writes=False, source_files=len(reports),
                  source_rows=total, current_rows=fingerprint['rows'],
                  current_fingerprint=fingerprint,
                  current_uuid=identities[restore.PRODUCTION],
                  current_file_dates=len(expected_groups),
                  reviewed_extra_rows=drift['extra_rows'],
                  reviewed_missing_rows=drift['missing_rows'],
                  affected_file_dates=drift['affected_file_dates'],
                  drift_sha256=drift['drift_sha256'],
                  shadow_table='hku_base.' + SHADOW,
                  preserved_backups=[
                      'hku_base.historyfinance_restore_20261015',
                      'hku_base.' + SHADOW,
                  ])
    durable_json(CONTROL / 'preflight.json', result)
    return result


def compact(result, phase):
    names = ('status', 'production_writes', 'source_files', 'source_rows',
             'current_rows', 'reviewed_extra_rows', 'reviewed_missing_rows',
             'affected_file_dates', 'drift_sha256',
             'shadow_table', 'restored_rows', 'restored_files', 'backup_table',
             'backup_rows')
    output = {name: result[name] for name in names if name in result}
    output['phase'] = phase
    return output


def run(phase):
    configure_restore()
    CONTROL.mkdir(parents=True, exist_ok=True)
    auth = json.loads(subprocess.check_output(
        ['sudo', '-n', 'python3', '-c', READER], text=True))
    db = MinuteDB(auth)
    reports = restore.source_reports()
    if phase == 'preflight':
        result = preflight(db, reports)
    elif phase == 'build':
        with redirect_stdout(io.StringIO()):
            result = restore.build(db, reports)
    else:
        result = restore.switch(db, reports)
    print(json.dumps(compact(result, phase), ensure_ascii=False, indent=2), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('phase', choices=('preflight', 'build', 'switch'))
    args = parser.parse_args()
    if os.name != 'posix' or os.environ.get('SUDO_USER') != 'chenhao':
        raise ValueError('Run through sudo from the chenhao login')
    configure_restore()
    CONTROL.mkdir(parents=True, exist_ok=True)
    import fcntl
    with (CONTROL / 'repair.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        run(args.phase)


if __name__ == '__main__':
    main()
