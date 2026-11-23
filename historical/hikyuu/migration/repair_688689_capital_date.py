"""Reviewed SH688689 capital-event date repair; preflight by default."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import uuid
from audit_official_weight_source import FIELDS, jsonl
from hikyuu_clickhouse_auth import load_auth
from hikyuu_daily_incremental import CONTROL, durable_json
from hikyuu_daily_recovery import assert_no_unresolved_writes
from import_first_minute_day import MinuteDB
from repair_reviewed_suogu import snapshot, STATE
from reviewed_weight_rules import assert_repair_clear
from run_hikyuu_daily_incremental import daily_run_lock
from sync_hikyuu_daily_reference_updates import insert_json, table_metadata, writer_lock

ROOT = CONTROL / 'capital-date-688689-20261031'
OLD = dict(zip(FIELDS, ['SH', '688689', 20260930, 0, 0, 0, 0, 0,
                       14496.0146484375, 14496.0146484375, 0]))
NEW = dict(OLD, date=20261030)
OLD_KEY, NEW_KEY = ('SH', '688689', 20260930), ('SH', '688689', 20261030)
ANNOUNCEMENT = 'https://epaper.cs.com.cn/zgzqb/html/2026-10/27/nw.D110000zgzqb_20261027_7-B026.htm'


def validate_raw(raw):
    if not isinstance(raw, list) or not raw:
        raise ValueError('Empty native source')
    events = [r for r in raw if (r['year'], r['month'], r['day']) == (2026, 10, 30)]
    if len(events) != 1 or any((r['year'], r['month'], r['day']) == (2026, 9, 30) for r in raw):
        raise ValueError('Native source dates differ from reviewed evidence')
    row = events[0]
    if row['category'] != 5 or any(row.get(k) != v for k, v in {
        'panqianliutong': 14490.8037109375, 'panhouliutong': 14496.0146484375,
        'qianzongguben': 14490.8037109375, 'houzongguben': 14496.0146484375}.items()):
        raise ValueError('Native capital event changed')
    if any(row.get(k) not in (None, 0) for k in ('fenhong', 'peigujia', 'songzhuangu', 'peigu', 'suogu')):
        raise ValueError('Unexpected price action in capital event')


def capture():
    from pytdx.hq import TdxHq_API
    api = TdxHq_API()
    try:
        if not api.connect('180.101.48.170', 7709, time_out=5):
            raise ValueError('TDX unavailable')
        first = api.get_xdxr_info(1, '688689')
        second = api.get_xdxr_info(1, '688689')
    finally:
        api.disconnect()
    validate_raw(first)
    if first != second:
        raise ValueError('TDX source changed during capture')
    return first


def delete_sql(row):
    if row not in (OLD, NEW):
        raise ValueError('Unreviewed deletion refused')
    filters = ["market='SH'", "code='688689'", 'date=' + str(row['date'])]
    filters += [k + '=' + repr(row[k]) for k in FIELDS[3:]]
    return 'ALTER TABLE hku_base.stkweight DELETE WHERE ' + ' AND '.join(filters) + ' SETTINGS mutations_sync=2'


def repair(db, execute=False, restore=False):
    ROOT.mkdir(parents=True, exist_ok=True)
    attempt = ROOT / ('restore-attempt.json' if restore else 'attempt.json')
    if attempt.exists():
        raise ValueError('Attempt already exists; inspect receipt before retry')
    assert_no_unresolved_writes(CONTROL)
    metadata = table_metadata(db)
    before = snapshot(db)
    if restore:
        if not execute or not (ROOT / 'attempt.json').exists():
            raise ValueError('Restore requires --execute and an existing repair attempt')
        state = json.loads(STATE.read_text())
        if state.get('plan_directory') != str(ROOT):
            raise ValueError('Another repair owns recovery state')
        plan = json.loads((ROOT / 'plan.json').read_text())
        if hashlib.sha256((ROOT / 'before.jsonl').read_bytes()).hexdigest() != plan['before_sha256'] or metadata != plan['metadata']:
            raise ValueError('Backup or table identity changed')
        if before.get(OLD_KEY) not in (None, OLD) or before.get(NEW_KEY) not in (None, NEW):
            raise ValueError('Target records changed')
        if OLD_KEY not in before and NEW_KEY not in before:
            raise ValueError('Both event records disappeared')
        desired = dict(before)
        desired[OLD_KEY] = OLD
        desired.pop(NEW_KEY, None)
        insert, remove = OLD, NEW
    else:
        assert_repair_clear(CONTROL)
        raw = capture()
        if before.get(OLD_KEY) != OLD or NEW_KEY in before:
            raise ValueError('Live rows differ from reviewed precondition')
        payload = jsonl([before[k] for k in sorted(before)])
        with (ROOT / 'before.jsonl').open('wb') as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        plan = dict(old=OLD, new=NEW, metadata=metadata, announcement=ANNOUNCEMENT,
                    before_sha256=hashlib.sha256(payload).hexdigest(), raw=raw)
        durable_json(ROOT / 'plan.json', plan)
        if not execute:
            return dict(status='CAPITAL_DATE_PREFLIGHT_NO_WRITES', production_writes=False,
                        backup_rows=len(before), old_date=OLD['date'], new_date=NEW['date'], report_directory=str(ROOT))
        desired = dict(before)
        desired[NEW_KEY] = NEW
        del desired[OLD_KEY]
        insert, remove = NEW, OLD
    if snapshot(db) != before or table_metadata(db) != metadata:
        raise ValueError('Table changed during preflight')
    receipt = dict(status='PENDING', plan_directory=str(ROOT), query_ids=[], restore=restore)
    durable_json(STATE, receipt)
    durable_json(attempt, receipt)

    def mark():
        query = 'capital-date-688689-' + uuid.uuid4().hex
        receipt['query_ids'].append(query)
        durable_json(attempt, receipt)
        return query

    insert_key = insert['market'], insert['code'], insert['date']
    intermediate = dict(before)
    if insert_key not in before:
        insert_json(db, 'stkweight', FIELDS, [insert], mark())
        intermediate[insert_key] = insert
    if snapshot(db) != intermediate:
        raise ValueError('Replacement insert failed exact verification')
    remove_key = remove['market'], remove['code'], remove['date']
    if remove_key in before:
        db.request(delete_sql(remove), write=True, query_id=mark())
    if snapshot(db) != desired or table_metadata(db) != metadata:
        raise ValueError('Final full-table verification failed')
    receipt.update(status='RESTORED_REQUIRES_REVIEW' if restore else 'VERIFIED', production_writes=True,
                   other_weight_rows_unchanged=True)
    durable_json(attempt, receipt)
    durable_json(ROOT / ('restore-report.json' if restore else 'report.json'), receipt)
    durable_json(STATE, receipt)
    return receipt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--execute', action='store_true')
    parser.add_argument('--restore', action='store_true')
    args = parser.parse_args()
    if os.name != 'posix' or os.geteuid() != 0:
        raise ValueError('Use sudo on Linux')
    auth = load_auth()
    try:
        with daily_run_lock(), writer_lock():
            result = repair(MinuteDB(auth), args.execute, args.restore)
        print(json.dumps(result))
        return 0
    except Exception as exc:
        print(json.dumps(dict(status='CAPITAL_DATE_STOPPED_REQUIRES_REVIEW',
                              error=str(exc).replace(auth['pwd'], '[REDACTED]'), report_directory=str(ROOT))))
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
