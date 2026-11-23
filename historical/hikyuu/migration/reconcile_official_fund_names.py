"""Reconcile existing fund names to the pinned installed-Hikyuu fund source."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import uuid

from import_first_daily_batch import durable_json
from import_first_minute_day import MinuteDB
from import_official_fund_gap import source_rows
from probe_qmt_920680 import READER
from test_qmt_isolated import BASE


FIELDS = ('market', 'code', 'name', 'type', 'valid', 'startDate', 'endDate')
EXPECTED_STOCK_ROWS = 8686
EXPECTED_SOURCE_ROWS = 8330
EXPECTED_FUND_ROWS = 2151
EXPECTED_NAME_CHANGES = 61


def plan(source, target):
    if len(source) != EXPECTED_SOURCE_ROWS or len(target) != EXPECTED_STOCK_ROWS:
        raise ValueError('Pinned source or stock directory count changed')
    target_by_key = {(row['market'], row['code']): row for row in target}
    if len(target_by_key) != len(target):
        raise ValueError('Duplicate target stock identity')
    funds = [row for row in source if row['source'] == 'fund']
    if len(funds) != EXPECTED_FUND_ROWS:
        raise ValueError('Pinned official fund count changed')
    changes = []
    for row in funds:
        key = (row['market'], row['code'])
        current = target_by_key.get(key)
        if current is None or int(current['type']) not in (4, 5) or int(current['valid']) != 1:
            raise ValueError('Official fund identity, type or validity differs: ' + str(key))
        if current['name'] != row['name']:
            changes.append(dict(market=row['market'], code=row['code'],
                                old_name=current['name'], new_name=row['name']))
    changes.sort(key=lambda row: (row['market'], row['code']))
    if len(changes) != EXPECTED_NAME_CHANGES or any(row['market'] != 'SH' for row in changes):
        raise ValueError('Official fund-name difference set changed')
    return changes


def read_target(db):
    columns = db.rows("SELECT name,type,position FROM system.columns WHERE database='hku_base' "
                      "AND `table`='stock' ORDER BY position")
    if [(row['name'], row['type']) for row in columns] != [
            ('market', 'String'), ('code', 'String'), ('name', 'String'),
            ('type', 'Int32'), ('valid', 'Int32'), ('startDate', 'Int32'), ('endDate', 'Int32')]:
        raise ValueError('Official stock-directory schema changed')
    pending = db.rows("SELECT `table` FROM system.mutations WHERE database='hku_base' "
                      "AND `table`='stock' AND NOT is_done")
    if pending:
        raise ValueError('Pending stock-directory mutation')
    return db.rows('SELECT ' + ','.join(FIELDS) + ' FROM hku_base.stock ORDER BY market,code')


def mutation_sql(changes):
    # Names are UTF-8 hex literals; only pinned six-digit codes enter SQL text.
    clauses = []
    codes = []
    for row in changes:
        code = row['code']
        if len(code) != 6 or not code.isdigit():
            raise ValueError('Invalid official fund code')
        clauses.extend((f"code='{code}'", f"unhex('{row['new_name'].encode().hex()}')"))
        codes.append(f"'{code}'")
    return ("ALTER TABLE hku_base.stock UPDATE name=multiIf(" + ','.join(clauses)
            + ",name) WHERE market='SH' AND code IN (" + ','.join(codes)
            + ') SETTINGS mutations_sync=2')


def execute(db, source, before, changes, report, output):
    import fcntl
    root = output.parent
    lock_fd = os.open(root / 'writer.lock', os.O_CREAT | os.O_RDWR, 0o600)
    fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    if any((run / 'attempt.json').exists() for run in root.glob('run_*') if run != output):
        raise ValueError('Prior fund-name mutation attempt exists; review before retry')
    if read_target(db) != before or plan(source, before) != changes:
        raise ValueError('Stock directory changed since preflight')
    query_id = 'hikyuu-official-fund-names-' + uuid.uuid4().hex
    durable_json(output / 'attempt.json', dict(status='MUTATION_MAYBE', query_id=query_id,
                                               candidate_sha256=report['candidate_sha256']))
    db.request(mutation_sql(changes), write=True, query_id=query_id)
    actual = read_target(db)
    expected_by_key = {(row['market'], row['code']): dict(row) for row in before}
    for row in changes:
        expected_by_key[(row['market'], row['code'])]['name'] = row['new_name']
    expected = [expected_by_key[key] for key in sorted(expected_by_key)]
    if actual != expected:
        raise ValueError('Official fund-name full-directory readback differs')
    durable_json(output / 'attempt.json', dict(status='MUTATION_SQL_VERIFIED', query_id=query_id))
    report.update(status='MUTATION_SQL_VERIFIED', production_writes=True,
                  mutation_sent_this_run=True, query_id=query_id,
                  target_rows_after=len(actual),
                  verification='Exact full stock-directory readback')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--execute', action='store_true')
    args = parser.parse_args()
    auth = json.loads(subprocess.check_output(['sudo', '-n', 'python3', '-c', READER], text=True))
    db = MinuteDB(auth)
    source = source_rows()
    before = read_target(db)
    changes = plan(source, before)
    payload = ''.join(json.dumps(row, ensure_ascii=False, sort_keys=True) + '\n'
                      for row in changes).encode()
    root = BASE / 'official_fund_name_reconciliation'
    root.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='run_', dir=root))
    (output / 'candidates.jsonl').write_bytes(payload)
    report = dict(status='PREPARED_NO_WRITES', production_writes=False,
                  mutation_sent_this_run=False, candidate_rows=len(changes),
                  candidate_sha256=hashlib.sha256(payload).hexdigest(),
                  target_rows_before=len(before), report_directory=str(output),
                  examples=changes[:10])
    durable_json(output / 'report.json', report)
    try:
        if args.execute:
            execute(db, source, before, changes, report, output)
    except Exception as exc:
        report.update(status='STOPPED_REQUIRES_REVIEW', error=str(exc))
        raise
    finally:
        durable_json(output / 'report.json', report)
        print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)


if __name__ == '__main__':
    main()
