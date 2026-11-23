"""Append pinned official ETF identities and missing Hikyuu prefix rules once."""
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
from prepare_official_fund_gap import SOURCE_DIRECTORY, SOURCE_SHA256
from probe_qmt_920680 import READER
from test_qmt_isolated import BASE


RULES = (('SH', '520', 5), ('SH', '526', 5), ('SH', '530', 5),
         ('SH', '551', 5), ('SZ', '158', 5))
EXPECTED_BANDS = {('SH', '520'): 47, ('SH', '526'): 6,
                  ('SH', '530'): 14, ('SH', '551'): 12, ('SZ', '158'): 40}
STOCK_COLUMNS = ('market', 'code', 'name', 'type', 'valid', 'startDate', 'endDate')
RULE_COLUMNS = ('id', 'market', 'codepre', 'type', 'description')
STOCK_DATE = 20261015  # Date of the pinned official directory source snapshot.


def source_rows():
    payload = (SOURCE_DIRECTORY / 'official-source-snapshot.jsonl').read_bytes()
    if hashlib.sha256(payload).hexdigest() != SOURCE_SHA256:
        raise ValueError('Pinned official directory source changed')
    receipt = json.loads((SOURCE_DIRECTORY / 'report.json').read_text())
    if (receipt.get('status') != 'OFFICIAL_DIRECTORY_SOURCES_COMPARED_NO_WRITES'
            or receipt.get('source_sha256') != SOURCE_SHA256):
        raise ValueError('Pinned official directory receipt changed')
    return [json.loads(line) for line in payload.splitlines()]


def build_plan(source, stocks, rules):
    if len(source) != 8330 or len(stocks) != 8566 or len(rules) != 38:
        raise ValueError('Source, stock directory, or prefix rules changed')
    stock_keys = {(row['market'], row['code']) for row in stocks}
    rule_keys = {(row['market'], row['codepre']) for row in rules}
    rule_ids = {int(row['id']) for row in rules}
    if (len(stock_keys) != len(stocks) or len(rule_keys) != len(rules)
            or len(rule_ids) != len(rules)):
        raise ValueError('Duplicate target identity')
    for market, prefix, _ in RULES:
        if (market, prefix) in rule_keys:
            raise ValueError(f'Proposed prefix rule already exists: {market}{prefix}')
        if any(row['source'] == 'stock' and row['market'] == market
               and row['code'].startswith(prefix) for row in source):
            raise ValueError(f'Official stock source overlaps proposed ETF prefix: {market}{prefix}')
        if any(row['market'] == market and row['code'].startswith(prefix)
               and int(row['type']) != 5 for row in stocks):
            raise ValueError(f'Existing non-ETF security overlaps proposed prefix: {market}{prefix}')
    missing = [row for row in source if row['source'] == 'fund'
               and (row['market'], row['code']) not in stock_keys]
    counts = {(market, prefix): sum(row['market'] == market and row['code'].startswith(prefix)
                                    for row in missing)
              for market, prefix, _ in RULES}
    if len(missing) != 119 or counts != EXPECTED_BANDS:
        raise ValueError('Missing fund set no longer matches pinned prefix bands')
    if any(not any(row['market'] == market and row['code'].startswith(prefix)
                   for market, prefix, _ in RULES) or 'ETF' not in row['name'].upper()
           for row in missing):
        raise ValueError('Unclassified or non-ETF official fund')
    candidates = [dict(market=row['market'], code=row['code'], name=row['name'],
                       type=5, valid=1, startDate=STOCK_DATE, endDate=99999999)
                  for row in missing]
    candidates.sort(key=lambda row: (row['market'], row['code']))
    if len({(row['market'], row['code']) for row in candidates}) != len(candidates):
        raise ValueError('Duplicate official fund identity')
    next_id = max(rule_ids) + 1
    new_rules = [dict(id=next_id + index, market=market, codepre=prefix,
                      type=kind, description='上证ETF' if market == 'SH' else '深证ETF')
                 for index, (market, prefix, kind) in enumerate(RULES)]
    return candidates, new_rules, counts


def read_target(db):
    stocks = db.rows('SELECT market,code,name,type,valid,startDate,endDate FROM hku_base.stock ORDER BY market,code')
    rules = db.rows('SELECT id,market,codepre,type,description FROM hku_base.coderuletype ORDER BY id')
    pending = db.rows("SELECT `table`,count() AS pending FROM system.mutations "
                      "WHERE database='hku_base' AND `table` IN ('stock','coderuletype') "
                      "AND NOT is_done GROUP BY `table`")
    if pending:
        raise ValueError('Pending mutation on stock directory or prefix rules')
    return stocks, rules


def check_schema(db):
    columns = db.rows("SELECT `table`,name,type,position FROM system.columns "
                      "WHERE database='hku_base' AND `table` IN ('stock','coderuletype') "
                      "ORDER BY `table`,position")
    by_table = {table: [row['name'] for row in columns if row['table'] == table]
                for table in ('stock', 'coderuletype')}
    if by_table != {'stock': list(STOCK_COLUMNS), 'coderuletype': list(RULE_COLUMNS)}:
        raise ValueError(f'Official target columns differ: {by_table}')
    return columns


def insert_once(db, table, columns, rows, query_id):
    sql = (f"INSERT INTO hku_base.{table} ({','.join(columns)}) FORMAT JSONEachRow\n"
           + ''.join(json.dumps(row, ensure_ascii=False, allow_nan=False) + '\n' for row in rows))
    db.request(sql, write=True, query_id=query_id)


def execute(db, report, output, stocks, rules, candidates, new_rules):
    import fcntl
    # Keep the advisory lock until process exit, including uncertain insert failures.
    root = output.parent
    lock_fd = os.open(root / 'writer.lock', os.O_CREAT | os.O_RDWR, 0o600)
    fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    if any((run / 'attempt.json').exists() for run in root.glob('run_*') if run != output):
        raise ValueError('Prior fund-gap insert attempt exists; review before any resend')
    actual_stocks, actual_rules = read_target(db)
    if actual_stocks != stocks or actual_rules != rules:
        raise ValueError('Directory or prefix rules changed since preflight')
    attempt = dict(status='PREPARED', candidate_sha256=report['candidate_sha256'],
                   source_sha256=SOURCE_SHA256)
    durable_json(output / 'attempt.json', attempt)
    rule_id = 'hikyuu-official-fund-rules-' + uuid.uuid4().hex
    attempt.update(status='RULE_INSERT_MAYBE', rule_query_id=rule_id)
    durable_json(output / 'attempt.json', attempt)
    insert_once(db, 'coderuletype', RULE_COLUMNS, new_rules, rule_id)
    actual_stocks, actual_rules = read_target(db)
    if actual_stocks != stocks or actual_rules != sorted(rules + new_rules,
                                                           key=lambda row: row['id']):
        raise ValueError('Prefix-rule readback differs or directory changed')
    attempt['status'] = 'RULES_VERIFIED'
    durable_json(output / 'attempt.json', attempt)
    stock_id = 'hikyuu-official-fund-directory-' + uuid.uuid4().hex
    attempt.update(status='STOCK_INSERT_MAYBE', stock_query_id=stock_id)
    durable_json(output / 'attempt.json', attempt)
    insert_once(db, 'stock', STOCK_COLUMNS, candidates, stock_id)
    actual_stocks, actual_rules = read_target(db)
    if (actual_rules != sorted(rules + new_rules, key=lambda row: row['id'])
            or actual_stocks != sorted(stocks + candidates,
                                       key=lambda row: (row['market'], row['code']))):
        raise ValueError('Stock-directory readback differs')
    attempt['status'] = 'IMPORTED_SQL_VERIFIED'
    durable_json(output / 'attempt.json', attempt)
    report.update(status='IMPORTED_SQL_VERIFIED', production_writes=True,
                  insert_sent_this_run=True, rule_query_id=rule_id, stock_query_id=stock_id,
                  target_stock_rows_after=len(actual_stocks), target_rule_rows_after=len(actual_rules))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--execute', action='store_true')
    args = parser.parse_args()
    auth = json.loads(subprocess.check_output(['sudo', '-n', 'python3', '-c', READER], text=True))
    db = MinuteDB(auth)
    source = source_rows()
    columns = check_schema(db)
    stocks, rules = read_target(db)
    candidates, new_rules, counts = build_plan(source, stocks, rules)
    payload = ''.join(json.dumps(row, ensure_ascii=False, sort_keys=True) + '\n' for row in candidates).encode()
    root = BASE / 'official_fund_gap_production'
    root.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='run_', dir=root))
    (output / 'candidates.jsonl').write_bytes(payload)
    durable_json(output / 'rules.json', new_rules)
    durable_json(output / 'columns.json', columns)
    report = dict(status='PREPARED_NO_WRITES', production_writes=False,
                  insert_sent_this_run=False, source_sha256=SOURCE_SHA256,
                  candidate_sha256=hashlib.sha256(payload).hexdigest(),
                  candidate_rows=len(candidates), rule_rows=len(new_rules),
                  by_prefix=[dict(market=market, prefix=prefix, rows=counts[(market, prefix)])
                             for market, prefix, _ in RULES],
                  target_stock_rows_before=len(stocks), target_rule_rows_before=len(rules),
                  report_directory=str(output))
    durable_json(output / 'report.json', report)
    try:
        if args.execute:
            execute(db, report, output, stocks, rules, candidates, new_rules)
    except Exception as exc:
        report.update(status='STOPPED_REQUIRES_REVIEW', error=str(exc))
        raise
    finally:
        durable_json(output / 'report.json', report)
        print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)


if __name__ == '__main__':
    main()
