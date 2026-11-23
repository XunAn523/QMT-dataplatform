"""Read-only full current-finance target check after stock-directory updates."""
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile

from collect_official_current_finance import OFFICIAL_SHA256
from import_current_finance import COLUMNS_SQL, DDL_SQL, HELD_SH_CODES, PINNED, TARGET_SQL
from import_first_daily_batch import durable_json
from import_first_minute_day import MinuteDB
from probe_qmt_920680 import READER
from test_qmt_isolated import BASE


def pinned_rows(base=BASE):
    candidates = []
    held = []
    for market, (folder_name, source_count, candidate_count,
                 candidate_hash, held_hash) in PINNED.items():
        folder = base / folder_name
        receipt = json.loads((folder / 'report.json').read_text(encoding='utf-8'))
        expected_status = ('CANDIDATE_REVIEW_REQUIRED' if source_count != candidate_count
                           else 'OFFICIAL_CURRENT_FINANCE_CANDIDATE_ONLY')
        if (receipt.get('status') != expected_status or receipt.get('market') != market
                or receipt.get('official_module_sha256') != OFFICIAL_SHA256
                or receipt.get('source_records') != source_count
                or receipt.get('candidate_rows') != candidate_count
                or receipt.get('held_rows') != source_count - candidate_count
                or receipt.get('missing_stocks') != 0):
            raise ValueError('Pinned current-finance collection receipt changed: ' + market)
        for filename, digest, sink in (
                ('stkfinance-candidate.jsonl', candidate_hash, candidates),
                ('held-finance.jsonl', held_hash, held)):
            payload = (folder / filename).read_bytes()
            if hashlib.sha256(payload).hexdigest() != digest:
                raise ValueError('Pinned current-finance file changed: ' + filename)
            sink.extend(json.loads(line) for line in payload.splitlines())
    if len(candidates) != 5573 or len(held) != 12:
        raise ValueError('Pinned current-finance row counts changed')
    identities = {(row['source']['market'], row['source']['code'],
                   row['source']['updated_date'], row['reason']) for row in held}
    if identities != {('SH', code, 0, 'INVALID_UPDATED_DATE') for code in HELD_SH_CODES}:
        raise ValueError('Held zero-date index finance records changed')
    return sorted(candidates, key=lambda row: (row['market'], row['code'], row['updated_date']))


def audit(db, expected):
    columns = db.rows(COLUMNS_SQL)
    ddl = db.rows(DDL_SQL)
    if len(columns) != 37 or len(ddl) != 1 or ddl[0]['engine'] != 'MergeTree':
        raise ValueError('Current-finance schema changed')
    pending = db.rows("SELECT count() AS n FROM system.mutations WHERE database='hku_base' "
                      "AND table='stkfinance' AND NOT is_done")
    if int(pending[0]['n']):
        raise ValueError('Pending current-finance mutation')
    actual = db.rows(TARGET_SQL)
    if actual != expected:
        raise ValueError('Current-finance full target differs from pinned candidates: '
                         + json.dumps(summarize_diff(expected, actual), ensure_ascii=False))
    if db.rows(COLUMNS_SQL) != columns or db.rows(DDL_SQL) != ddl:
        raise ValueError('Current-finance schema changed during audit')
    return len(actual)


def summarize_diff(expected, actual):
    def by_key(rows):
        index = {}
        for row in rows:
            key = (row['market'], row['code'], row['updated_date'])
            index.setdefault(key, []).append(row)
        return index

    source = by_key(expected)
    target = by_key(actual)
    missing = sorted(source.keys() - target.keys())
    extra = sorted(target.keys() - source.keys())
    changed = []
    for key in sorted(source.keys() & target.keys()):
        if source[key] != target[key]:
            fields = sorted({field for left, right in zip(source[key], target[key])
                             for field in left.keys() | right.keys()
                             if left.get(field) != right.get(field)})
            changed.append(dict(key=key, source_multiplicity=len(source[key]),
                                target_multiplicity=len(target[key]), fields=fields))
    return dict(source_rows=len(expected), target_rows=len(actual),
                missing_keys=len(missing), missing_examples=missing[:5],
                extra_keys=len(extra), extra_examples=extra[:5],
                changed_keys=len(changed), changed_examples=changed[:5])


def main():
    root = BASE / 'current_finance_target_audit'
    root.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='run_', dir=root))
    report = dict(status='STARTED_NO_WRITES', production_writes=False,
                  report_directory=str(output))
    durable_json(output / 'report.json', report)
    try:
        expected = pinned_rows()
        auth = json.loads(subprocess.check_output(['sudo', '-n', 'python3', '-c', READER],
                                                   text=True))
        count = audit(MinuteDB(auth), expected)
        report.update(status='CURRENT_FINANCE_TARGET_VERIFIED_NO_WRITES',
                      source_rows=len(expected), target_rows=count,
                      held_zero_date_index_rows=12,
                      verification='Exact full row-by-row target comparison')
    except Exception as exc:
        report.update(status='AUDIT_STOPPED_NO_WRITES', error=str(exc))
        raise
    finally:
        durable_json(output / 'report.json', report)
        print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)


if __name__ == '__main__':
    main()
