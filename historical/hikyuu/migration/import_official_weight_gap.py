"""Append the pinned missing SH weight rows after a read-only official audit."""
import argparse
import datetime
import hashlib
import json
import math
import os
from pathlib import Path
import subprocess
import tempfile
import uuid

from audit_official_weight_source import FIELDS, OFFICIAL_SHA256, compare, fingerprint, target_rows
from import_first_daily_batch import durable_json
from import_first_minute_day import MinuteDB
from probe_qmt_920680 import READER
from test_qmt_isolated import BASE


AUDIT_ROOT = BASE / 'official_weight_source_audit'
EXPECTED_BEFORE = 69250
EXPECTED_MISSING = 74


def load_candidates(audit_dir):
    audit_dir = audit_dir.resolve()
    if audit_dir.parent != AUDIT_ROOT.resolve() or not audit_dir.name.startswith('run_sh_'):
        raise ValueError('Expected a pinned SH official-weight audit directory')
    receipt = json.loads((audit_dir / 'report.json').read_text())
    if (receipt.get('status') != 'SOURCE_TARGET_GAP_REVIEW_REQUIRED'
            or receipt.get('market') != 'SH'
            or receipt.get('official_module_sha256') != OFFICIAL_SHA256
            or receipt.get('source_rows') != EXPECTED_BEFORE + EXPECTED_MISSING
            or receipt.get('target_rows') != EXPECTED_BEFORE
            or receipt.get('missing_target_rows') != EXPECTED_MISSING
            or receipt.get('candidate_rows') != EXPECTED_MISSING
            or receipt.get('extra_target_rows') != 0
            or receipt.get('changed_value_rows') != 0):
        raise ValueError('Official SH weight audit is not the expected isolated gap')
    payload = (audit_dir / 'missing-candidates.jsonl').read_bytes()
    digest = hashlib.sha256(payload).hexdigest()
    if digest != receipt.get('candidate_sha256'):
        raise ValueError('Official weight candidate file changed')
    candidates = [json.loads(line) for line in payload.splitlines()]
    if len(candidates) != EXPECTED_MISSING:
        raise ValueError('Official weight candidate count changed')
    by_key = {}
    for row in candidates:
        if set(row) != set(FIELDS):
            raise ValueError('Official weight candidate columns changed')
        key = (row['market'], row['code'], int(row['date']))
        try:
            datetime.datetime.strptime(str(key[2]), '%Y%m%d')
        except ValueError as exc:
            raise ValueError('Invalid official weight candidate date') from exc
        if (key[0] != 'SH' or len(key[1]) != 6 or not key[1].isdigit()
                or key in by_key or any(isinstance(row[field], bool)
                                       or not isinstance(row[field], (int, float))
                                       or not math.isfinite(row[field]) for field in FIELDS[3:])):
            raise ValueError('Invalid or duplicate official weight candidate')
        by_key[key] = row
    if list(by_key) != sorted(by_key):
        raise ValueError('Official weight candidates are not sorted')
    by_code = [dict(code=code, rows=sum(key[1] == code for key in by_key))
               for code in sorted({key[1] for key in by_key})]
    if by_code != receipt.get('missing_by_code'):
        raise ValueError('Official weight candidate code breakdown changed')
    return receipt, by_key, digest


def preflight(db, receipt, candidates):
    columns = db.rows("SELECT name,type,position FROM system.columns WHERE database='hku_base' "
                      "AND `table`='stkweight' ORDER BY position")
    if [(row['name'], row['type']) for row in columns] != [
            (name, 'String' if index < 2 else 'Int32' if index == 2 else 'Float64')
            for index, name in enumerate(FIELDS)]:
        raise ValueError('Official weight target schema changed')
    pending = db.rows("SELECT `table` FROM system.mutations WHERE database='hku_base' "
                      "AND `table`='stkweight' AND NOT is_done")
    if pending:
        raise ValueError('Pending weight target mutation')
    before = fingerprint(db, 'SH')
    if before != receipt.get('target_fingerprint'):
        raise ValueError('SH weight target fingerprint changed')
    target = target_rows(db, 'SH')
    if len(target) != EXPECTED_BEFORE or candidates.keys() & target.keys():
        raise ValueError('SH weight target changed or candidate key already exists')
    codes = sorted({key[1] for key in candidates})
    stocks = db.rows('SELECT market,code,type,valid FROM hku_base.stock WHERE market=\'SH\'')
    stock_by_code = {row['code']: row for row in stocks}
    if len(stock_by_code) != len(stocks) or any(code not in stock_by_code or int(stock_by_code[code]['type']) != 5
           or int(stock_by_code[code]['valid']) != 1 for code in codes):
        raise ValueError('Missing candidate ETF metadata')
    return target, codes


def execute(db, receipt, candidates, report, output, target):
    import fcntl
    root = output.parent
    lock_fd = os.open(root / 'writer.lock', os.O_CREAT | os.O_RDWR, 0o600)
    fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    if any((run / 'attempt.json').exists() for run in root.glob('run_*') if run != output):
        raise ValueError('Prior SH weight gap insert attempt exists; review before retry')
    if preflight(db, receipt, candidates)[0] != target:
        raise ValueError('SH weight target changed since preflight')
    query_id = 'hikyuu-official-sh-weight-gap-' + uuid.uuid4().hex
    durable_json(output / 'attempt.json', dict(status='INSERT_MAYBE', query_id=query_id,
                                               candidate_sha256=report['candidate_sha256']))
    sql = ('INSERT INTO hku_base.stkweight (' + ','.join(FIELDS) + ') FORMAT JSONEachRow\n'
           + ''.join(json.dumps(candidates[key], ensure_ascii=False, allow_nan=False) + '\n'
                     for key in candidates))
    db.request(sql, write=True, query_id=query_id)
    actual = target_rows(db, 'SH')
    result = compare(target | candidates, actual)
    if (len(actual) != EXPECTED_BEFORE + EXPECTED_MISSING
            or result['missing_target_rows'] or result['extra_target_rows']
            or result['changed_value_rows']):
        raise ValueError('SH weight full-table readback differs')
    durable_json(output / 'attempt.json', dict(status='IMPORTED_SQL_VERIFIED', query_id=query_id))
    report.update(status='IMPORTED_SQL_VERIFIED', production_writes=True,
                  insert_sent_this_run=True, query_id=query_id,
                  target_rows_after=len(actual), verification='Exact full SH weight target readback')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--audit-dir', type=Path, required=True)
    parser.add_argument('--execute', action='store_true')
    args = parser.parse_args()
    receipt, candidates, digest = load_candidates(args.audit_dir)
    auth = json.loads(subprocess.check_output(['sudo', '-n', 'python3', '-c', READER], text=True))
    db = MinuteDB(auth)
    target, codes = preflight(db, receipt, candidates)
    root = BASE / 'official_weight_gap_production'
    root.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='run_', dir=root))
    report = dict(status='PREPARED_NO_WRITES', production_writes=False,
                  insert_sent_this_run=False, audit_directory=str(args.audit_dir.resolve()),
                  candidate_rows=len(candidates), candidate_sha256=digest,
                  candidate_codes=codes, target_rows_before=len(target),
                  report_directory=str(output))
    durable_json(output / 'report.json', report)
    try:
        if args.execute:
            execute(db, receipt, candidates, report, output, target)
    except Exception as exc:
        report.update(status='STOPPED_REQUIRES_REVIEW', error=str(exc))
        raise
    finally:
        durable_json(output / 'report.json', report)
        print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)


if __name__ == '__main__':
    main()
