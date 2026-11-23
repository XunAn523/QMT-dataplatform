"""Read-only diagnosis of post-restore historyfinance payload drift."""
from collections import Counter
import json
import subprocess
from urllib.error import HTTPError

from import_first_minute_day import MinuteDB
from import_official_history_finance_file import source_signature, target_signature
from probe_qmt_920680 import READER
from restore_official_history_finance import (
    CONTROL, PRODUCTION, SHADOW, checked_source, source_reports, table_meta,
)


FILE_DATE = 20141231
SOURCE_SCAN_LIMIT = 50000000
POST_RESTORE_OPERATIONS = (
    "SELECT query_kind,initial_user,count() AS requests,"
    "sum(written_rows) AS written_rows,min(event_time) AS first,"
    "max(event_time) AS last FROM system.query_log "
    "WHERE event_date>=toDate('2026-10-15') "
    "AND event_time>=toDateTime('2026-10-15 14:40:30') "
    "AND type='QueryFinish' AND has(tables,'hku_base.historyfinance') "
    "AND query_kind NOT IN ('Select','Show','Explain') "
    "GROUP BY query_kind,initial_user ORDER BY first,query_kind,initial_user"
)
LATEST_PARTS = (
    "SELECT name,rows,partition,modification_time FROM system.parts "
    "WHERE database='hku_base' AND `table`='historyfinance' AND active=1 "
    "ORDER BY modification_time DESC,name LIMIT 3"
)
PENDING_MUTATIONS = (
    "SELECT mutation_id,create_time,command,latest_fail_reason FROM system.mutations "
    "WHERE database='hku_base' AND `table`='historyfinance' AND NOT is_done "
    "ORDER BY create_time DESC LIMIT 3"
)


def examples(counter, limit=3):
    return [dict(market=key[0], code=key[1], report_date=key[2],
                 value_bytes=key[4], payload_sha256=key[5], multiplicity=count)
            for key, count in list(counter.items())[:limit]]


def safe_rows(db, sql, **kwargs):
    try:
        return dict(rows=db.rows(sql, **kwargs))
    except HTTPError as exc:
        detail = exc.read().decode('utf-8', errors='replace').strip()
        return dict(error=('HTTP ' + str(exc.code) + ': ' + detail)[:800])
    except Exception as exc:
        return dict(error=(type(exc).__name__ + ': ' + str(exc))[:800])


def selected_source():
    selected = [(entry, pinned) for entry, pinned in source_reports()
                if entry['file_date'] == FILE_DATE]
    if len(selected) != 1:
        raise ValueError('Pinned 20141231 source is absent or duplicated')
    entry, pinned = selected[0]
    return entry, source_signature(checked_source(entry, pinned), FILE_DATE)


def main():
    receipt = json.loads((CONTROL / 'switch.json').read_text(encoding='utf-8'))
    if (receipt.get('status') != 'RESTORED_SQL_VERIFIED'
            or receipt.get('production_writes') is not True):
        raise ValueError('Completed historyfinance restore receipt is absent')
    auth = json.loads(subprocess.check_output(
        ['sudo', '-n', 'python3', '-c', READER], text=True))
    db = MinuteDB(auth)
    entry, source = selected_source()
    live = target_signature(db, FILE_DATE, PRODUCTION)
    backup = target_signature(db, FILE_DATE, SHADOW)
    extra, missing = live - source, source - live
    live_meta, backup_meta = table_meta(db, PRODUCTION), table_meta(db, SHADOW)
    identity = {
        'expected_live_uuid': receipt['restored_uuid'],
        'actual_live_uuid': None if live_meta is None else live_meta['uuid'],
        'expected_backup_uuid': receipt['backup_uuid'],
        'actual_backup_uuid': None if backup_meta is None else backup_meta['uuid'],
    }
    identity['matches_restore_receipt'] = (
        identity['actual_live_uuid'] == identity['expected_live_uuid']
        and identity['actual_backup_uuid'] == identity['expected_backup_uuid'])
    result = dict(
        status='HISTORY_FINANCE_POST_RESTORE_DRIFT_DIAGNOSED_NO_WRITES',
        production_writes=False, file=entry['filename'], file_date=FILE_DATE,
        source_rows=sum(source.values()), live_rows=sum(live.values()),
        backup_rows=sum(backup.values()),
        extra_rows=sum(extra.values()), missing_rows=sum(missing.values()),
        live_equals_source=(live == source), live_equals_backup=(live == backup),
        extra_matching_backup_rows=sum((extra & backup).values()),
        missing_present_in_backup_rows=sum((missing & backup).values()),
        extra_examples=examples(extra), missing_examples=examples(missing),
        table_identity=identity,
        post_restore_operations=safe_rows(
            db, POST_RESTORE_OPERATIONS, max_rows_to_read=SOURCE_SCAN_LIMIT),
        pending_mutations=safe_rows(db, PENDING_MUTATIONS),
        latest_live_parts=safe_rows(db, LATEST_PARTS),
        limitations=('Query-log retention may omit old operations; part modification '
                     'times can reflect merges as well as inserts.'))
    print(json.dumps(result, ensure_ascii=False, indent=2), flush=True)


if __name__ == '__main__':
    main()
