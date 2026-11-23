"""Repair only the reviewed BJ920298 capital-event date, using native TDX evidence."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import sys
import uuid

from audit_official_weight_source import FIELDS, OFFICIAL_SHA256, ReadOnlySink, normalize_source, target_rows, jsonl
from hikyuu_clickhouse_auth import load_auth
from hikyuu_daily_incremental import CONTROL, connect_tdx, durable_json
from hikyuu_daily_recovery import assert_no_unresolved_writes
from import_first_minute_day import MinuteDB
from run_hikyuu_daily_incremental import daily_run_lock
from sync_hikyuu_daily_reference_updates import insert_json, table_metadata, writer_lock

ROOT = CONTROL / 'weight-date-repair-bj920298-20261029'
SUCCESS = 'REVIEWED_WEIGHT_DATE_REPAIRED_AND_EXACTLY_VERIFIED'
OLD = dict(zip(FIELDS, ['BJ', '920298', 20261026, 0, 0, 0, 0, 0,
                       8070.0, 1590.0, 0]))
NEW = dict(OLD, date=20261028)
PRIOR = dict(OLD, date=20261015, freeCount=1530.0)


class OneStock:
    def rows(self, sql):
        if sql.lower().replace('`', '').strip() != "select code from hku_base.stock where market='bj'":
            raise ValueError('Unexpected official stock selection')
        return [{'code': '920298'}]


class CapturedAPI:
    def __init__(self, raw):
        self.raw = raw
        self.calls = 0

    def get_xdxr_info(self, market, code):
        if (market, code) != (2, '920298'):
            raise ValueError('Unexpected official weight request')
        self.calls += 1
        return self.raw


def native_source():
    # Check installed bytes before importing/executing the official converter.
    module = Path(sys.prefix) / 'lib/python3.12/site-packages/hikyuu/data/pytdx_weight_to_clickhouse.py'
    if hashlib.sha256(module.read_bytes()).hexdigest() != OFFICIAL_SHA256:
        raise ValueError('Installed official weight importer changed')
    api = connect_tdx()
    try:
        raw = api.get_xdxr_info(2, '920298')
    finally:
        api.disconnect()
    from hikyuu.data.pytdx_weight_to_clickhouse import pytdx_import_weight_to_clickhouse
    return raw, converted_source(raw, pytdx_import_weight_to_clickhouse)


def converted_source(raw, importer):
    if not isinstance(raw, list) or not raw:
        raise ValueError('TDX weight source unavailable')
    events = [r for r in raw if (r['year'], r['month'], r['day']) == (2026, 10, 28)]
    if (len(events) != 1 or events[0]['category'] != 5
            or events[0].get('panqianliutong') != 1530.0
            or events[0].get('panhouliutong') != 1590.0
            or events[0].get('qianzongguben') != 8070.0
            or events[0].get('houzongguben') != 8070.0
            or any((r['year'], r['month'], r['day']) == (2026, 10, 26) for r in raw)):
        raise ValueError('Reviewed native capital event changed')
    sink, captured = ReadOnlySink(OneStock()), CapturedAPI(raw)
    count = importer(captured, sink, 'BJ')
    if (count != len(sink.records) or captured.calls != 1
            or sink.stock_queries != 1 or sink.weight_queries != 1):
        raise ValueError('Official conversion failed')
    source = normalize_source(sink.records, 'BJ')
    if (source.get(('BJ', '920298', 20261028)) != NEW
            or ('BJ', '920298', 20261026) in source
            or source.get(('BJ', '920298', 20261015)) != PRIOR):
        raise ValueError('Current TDX source no longer matches reviewed date correction')
    return source


def snapshot(db):
    return {key: row for market in ('BJ', 'SH', 'SZ')
            for key, row in target_rows(db, market).items()}


def delete_sql():
    predicates = ["market='BJ'", "code='920298'", 'date=20261026']
    predicates += [name + '=' + repr(OLD[name]) for name in FIELDS[3:]]
    return ('ALTER TABLE hku_base.stkweight DELETE WHERE ' + ' AND '.join(predicates)
            + ' SETTINGS mutations_sync=2')


def repair(db, execute=False):
    ROOT.mkdir(parents=True, exist_ok=True)
    attempt = ROOT / 'attempt.json'
    if attempt.exists():
        raise ValueError('Date repair already attempted; inspect saved receipt before rerun')
    assert_no_unresolved_writes(CONTROL)
    metadata = table_metadata(db)
    raw, source = native_source()
    before = snapshot(db)
    old_key, new_key = ('BJ', '920298', 20261026), ('BJ', '920298', 20261028)
    if (before.get(old_key) != OLD or new_key in before
            or before.get(('BJ', '920298', 20261015)) != PRIOR):
        raise ValueError('Live records no longer match reviewed incident; no writes')
    desired = dict(before)
    del desired[old_key]
    desired[new_key] = NEW
    payload = jsonl([before[k] for k in sorted(before)])
    with (ROOT / 'before.jsonl').open('wb') as stream:
        stream.write(payload)
        stream.flush()
        os.fsync(stream.fileno())
    durable_json(ROOT / 'source.json', dict(raw=raw, converted=list(source.values()),
                                          official_module_sha256=OFFICIAL_SHA256))
    plan = dict(old=OLD, new=NEW, table_metadata=metadata,
                before_sha256=hashlib.sha256(payload).hexdigest())
    durable_json(ROOT / 'plan.json', plan)
    if not execute:
        return dict(status='REVIEWED_WEIGHT_DATE_PREFLIGHT_VERIFIED_NO_WRITES',
                    production_writes=False, old_date=OLD['date'], new_date=NEW['date'],
                    report_directory=str(ROOT))
    # All references are compared again immediately before the first mutation.
    if snapshot(db) != before or table_metadata(db) != metadata:
        raise ValueError('Reference targets changed during date-repair preflight')
    query_ids = []

    def mark(action):
        query_id = 'hikyuu-reviewed-weight-date-' + uuid.uuid4().hex
        query_ids.append(query_id)
        durable_json(attempt, dict(status='PENDING_REQUIRES_REVIEW', action=action,
                                  query_ids=query_ids, production_writes=True, plan=plan))
        return query_id

    # Retain the old event until the replacement is read back exactly.
    insert_json(db, 'stkweight', FIELDS, [NEW], mark('insert-new-date'))
    intermediate = dict(before)
    intermediate[new_key] = NEW
    if snapshot(db) != intermediate:
        raise ValueError('Date repair insert verification failed; do not rerun')
    db.request(delete_sql(), write=True, query_id=mark('delete-reviewed-old-date'))
    if snapshot(db) != desired or table_metadata(db) != metadata:
        raise ValueError('Date repair final verification failed; do not rerun')
    report = dict(status=SUCCESS, production_writes=True, identity='BJ920298',
                  old_date=OLD['date'], new_date=NEW['date'],
                  other_weight_rows_unchanged=True, report_directory=str(ROOT))
    durable_json(ROOT / 'report.json', report)
    durable_json(attempt, dict(status=SUCCESS, query_ids=query_ids, plan=plan))
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--execute', action='store_true')
    args = parser.parse_args()
    if os.name != 'posix' or os.environ.get('SUDO_USER') != 'chenhao':
        raise ValueError('Run through sudo from chenhao')
    try:
        with daily_run_lock(), writer_lock():
            result = repair(MinuteDB(load_auth()), args.execute)
        print(json.dumps(result, ensure_ascii=False))
        return 0
    except Exception as exc:
        print(json.dumps(dict(status='REVIEWED_WEIGHT_DATE_REPAIR_STOPPED',
                              production_writes=None if (ROOT / 'attempt.json').exists() else False,
                              error=str(exc), report_directory=str(ROOT)), ensure_ascii=False))
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
