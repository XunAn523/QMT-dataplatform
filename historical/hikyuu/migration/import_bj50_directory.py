"""Add BJ899050 metadata from the Beijing Stock Exchange's index notice."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile
import uuid

from import_first_daily_batch import durable_json
from import_first_minute_day import MinuteDB
from prepare_official_fund_gap import SOURCE_DIRECTORY, SOURCE_SHA256
from probe_qmt_920680 import READER
from test_qmt_isolated import BASE


SOURCE_URL = 'https://www.bse.cn/important_news/200013826.html'
ROW = dict(market='BJ', code='899050', name='北证50成份指数', type=2,
           valid=1, startDate=20220429, endDate=99999999)
FIELDS = tuple(ROW)


def preflight(db):
    receipt = json.loads((SOURCE_DIRECTORY / 'report.json').read_text())
    bj_benchmarks = [row for row in receipt.get('benchmark_indices', [])
                     if row.get('market') == 'BJ' and row.get('code') == '899050']
    if (receipt.get('status') != 'OFFICIAL_DIRECTORY_SOURCES_COMPARED_NO_WRITES'
            or receipt.get('source_sha256') != SOURCE_SHA256
            or len(bj_benchmarks) != 1
            or bj_benchmarks[0]['official_name'] is not None
            or bj_benchmarks[0]['target'] is not None):
        raise ValueError('Official Hikyuu index-source audit changed')
    columns = db.rows("SELECT name,type,position FROM system.columns WHERE database='hku_base' "
                      "AND `table`='stock' ORDER BY position")
    if [row['name'] for row in columns] != list(FIELDS):
        raise ValueError('Official stock-directory schema changed')
    stocks = db.rows('SELECT market,code,name,type,valid,startDate,endDate FROM hku_base.stock ORDER BY market,code')
    if len(stocks) != 8685 or any(row['market'] == 'BJ' and row['code'] == '899050' for row in stocks):
        raise ValueError('Stock directory changed or BJ899050 already exists')
    rules = db.rows("SELECT id,market,codepre,type,description FROM hku_base.coderuletype "
                    "WHERE market='BJ' AND codepre='899'")
    if len(rules) != 1 or int(rules[0]['type']) != 2:
        raise ValueError('BJ899 index prefix rule missing or ambiguous')
    pending = db.rows("SELECT `table` FROM system.mutations WHERE database='hku_base' "
                      "AND `table`='stock' AND NOT is_done")
    if pending:
        raise ValueError('Pending stock-directory mutation')
    return stocks, rules[0]


def execute(db, report, output, stocks):
    import fcntl
    root = output.parent
    lock_fd = os.open(root / 'writer.lock', os.O_CREAT | os.O_RDWR, 0o600)
    fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    if any((run / 'attempt.json').exists() for run in root.glob('run_*') if run != output):
        raise ValueError('Prior BJ50 insert attempt exists; review before retry')
    if preflight(db)[0] != stocks:
        raise ValueError('Stock directory changed since preflight')
    query_id = 'hikyuu-bj50-directory-' + uuid.uuid4().hex
    durable_json(output / 'attempt.json', dict(status='INSERT_MAYBE', query_id=query_id))
    sql = ('INSERT INTO hku_base.stock (' + ','.join(FIELDS) + ') FORMAT JSONEachRow\n'
           + json.dumps(ROW, ensure_ascii=False) + '\n')
    db.request(sql, write=True, query_id=query_id)
    actual = db.rows('SELECT market,code,name,type,valid,startDate,endDate FROM hku_base.stock ORDER BY market,code')
    if actual != sorted(stocks + [ROW], key=lambda row: (row['market'], row['code'])):
        raise ValueError('BJ50 exact directory readback differs')
    durable_json(output / 'attempt.json', dict(status='IMPORTED_SQL_VERIFIED', query_id=query_id))
    report.update(status='IMPORTED_SQL_VERIFIED', production_writes=True,
                  insert_sent_this_run=True, query_id=query_id, target_rows_after=len(actual))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--execute', action='store_true')
    args = parser.parse_args()
    auth = json.loads(subprocess.check_output(['sudo', '-n', 'python3', '-c', READER], text=True))
    db = MinuteDB(auth)
    stocks, rule = preflight(db)
    root = BASE / 'official_bj50_directory'
    root.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='run_', dir=root))
    report = dict(status='PREPARED_NO_WRITES', production_writes=False,
                  insert_sent_this_run=False, source_url=SOURCE_URL,
                  source_note='BSE notice: BJ899050, base date 2022-04-29, published 2022-11-21; absent from pinned Hikyuu index list.',
                  candidate=ROW, prefix_rule=rule, target_rows_before=len(stocks),
                  report_directory=str(output))
    durable_json(output / 'report.json', report)
    try:
        if args.execute:
            execute(db, report, output, stocks)
    except Exception as exc:
        report.update(status='STOPPED_REQUIRES_REVIEW', error=str(exc))
        raise
    finally:
        durable_json(output / 'report.json', report)
        print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)


if __name__ == '__main__':
    main()
