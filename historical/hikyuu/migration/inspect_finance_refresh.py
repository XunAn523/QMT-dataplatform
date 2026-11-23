"""Capture finance refresh evidence without approving or writing database updates."""
import argparse
from collections import Counter
import hashlib
import importlib
import json
from pathlib import Path
import tempfile

from collect_official_current_finance import DEFAULT_TDX_HOST, OFFICIAL_SHA256
from hikyuu_daily_incremental import CONTROL
from import_current_finance import TARGET_SQL, read_jsonl
from import_first_daily_batch import durable_json
from test_qmt_isolated import PYTHON


def key(row):
    return row['market'], row['code'], int(row['updated_date'])


def classify(candidates, target):
    """Describe observations, without treating the reserved field as a report period."""
    current = {key(r): r for r in target}
    if len(current) != len(target) or len({key(r) for r in candidates}) != len(candidates):
        raise ValueError('Duplicate finance identities')
    events = []
    for row in candidates:
        old = current.get(key(row))
        if old is None:
            raise ValueError('Candidate identity missing from current target')
        if set(row) != set(old):
            raise ValueError('Finance field set changed')
        changes = {f: [old[f], row[f]] for f in row if old[f] != row[f]}
        category = ('UNCHANGED' if not changes else 'SHAREHOLDER_ONLY'
                    if set(changes) == {'gudongrenshu'} else 'OTHER_FIELDS')
        events.append(dict(key=list(key(row)), category=category, changes=changes,
                           before=old, candidate=row))
    return events


def capture(db, fetch, audit, root, code_files):
    report = json.loads(audit.read_text())
    candidates = read_jsonl(Path(report['changed_valid_candidate_file']),
                            report['changed_valid_candidate_sha256'])
    if not 1 <= len(candidates) <= 1000:
        raise ValueError('Expected 1..1000 finance candidates for bounded review')
    before = db.rows(TARGET_SQL)
    events = classify(candidates, before)
    identities = sorted({key(r)[:2] for r in candidates})
    if any(m not in ('SH', 'SZ', 'BJ') or len(c) != 6 or not c.isascii() or not c.isdigit()
           for m, c in identities):
        raise ValueError('Invalid candidate identity')
    root.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='capture_', dir=root))
    files = {}

    def save(name, value):
        durable_json(output / name, value)
        files[name] = hashlib.sha256((output / name).read_bytes()).hexdigest()

    save('audit.json', report)
    save('target-before.json', before)
    save('candidate-differences.json', events)
    for name, payload in code_files.items():
        (output / name).write_bytes(payload)
        files[name] = hashlib.sha256(payload).hexdigest()
    result = dict(status='FINANCE_REFRESH_CAPTURE_STARTED', production_writes=False,
                  report_directory=str(output), files=files, symbols=len(identities),
                  categories=dict(Counter(e['category'] for e in events)),
                  source_host=DEFAULT_TDX_HOST, source_port=7709,
                  approval=False)
    durable_json(output / 'report.json', result)
    try:
        # Separate connections/passes prevent consecutive reads on one socket
        # from being mistaken for independently repeated source observations.
        first = fetch(identities)
        save('native-first.json', first)
        second = fetch(identities)
        save('native-second.json', second)
        for values in (first, second):
            if set(values) != {m + '.' + c for m, c in identities}:
                raise ValueError('Native response coverage differs')
            for symbol, row in values.items():
                if not isinstance(row, dict) or row.get('code') != symbol.split('.')[1]:
                    raise ValueError('Missing or mismatched native identity: ' + symbol)
        after = db.rows(TARGET_SQL)
        if after != before:
            raise ValueError('Finance target changed during capture')
        summaries = []
        for e in events:
            market, code, date = e['key']
            symbol = market + '.' + code
            raw = second[symbol]
            differences = {f: [raw.get(f), v] for f, v in e['candidate'].items()
                           if f != 'market' and raw.get(f) != v}
            summaries.append(dict(key=e['key'], stable=first[symbol] == raw,
                native_updated_date=raw.get('updated_date'),
                native_date_matches=raw.get('updated_date') == date,
                native_candidate_differences=differences))
        save('native-comparison.json', summaries)
        transitions = Counter((e['before'].get('baoliu2'), e['candidate'].get('baoliu2'))
                              for e in events if e['category'] == 'OTHER_FIELDS')
        result.update(status='FINANCE_REFRESH_EVIDENCE_NOT_APPROVED',
            target_unchanged=True,
            stable_symbols=sum(s['stable'] for s in summaries),
            matching_dates=sum(s['native_date_matches'] for s in summaries),
            raw_candidate_exact_rows=sum(not s['native_candidate_differences'] for s in summaries),
            differing_fields=dict(Counter(f for s in summaries for f in s['native_candidate_differences'])),
            difference_examples=[dict(key=s['key'], differences=dict(
                list(s['native_candidate_differences'].items())[:4]))
                for s in summaries if s['native_candidate_differences']][:2],
            reserved_field_transitions=[dict(before=a, after=b, rows=n)
                                        for (a, b), n in transitions.items()])
    except Exception as exc:
        result.update(status='FINANCE_REFRESH_CAPTURE_FAILED_NO_DB_WRITES',
                      error_type=type(exc).__name__, error=str(exc))
        raise
    finally:
        durable_json(output / 'report.json', result)
        print(json.dumps({k: v for k, v in result.items() if k != 'files'}, ensure_ascii=False))
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--audit', type=Path, required=True)
    args = parser.parse_args()
    from pytdx.hq import TdxHq_API
    from hikyuu_clickhouse_auth import load_auth
    from import_first_minute_day import MinuteDB
    from run_hikyuu_daily_incremental import daily_run_lock
    from sync_hikyuu_daily_reference_updates import writer_lock
    module = Path(PYTHON).parent.parent / 'lib/python3.12/site-packages/hikyuu/data/pytdx_finance_to_clickhouse.py'
    payload = module.read_bytes()
    if hashlib.sha256(payload).hexdigest() != OFFICIAL_SHA256:
        raise ValueError('Installed official finance converter changed')
    native = importlib.import_module('pytdx.parser.get_finance_info')
    code_files = {'official-converter.py': payload, 'native-parser.py': Path(native.__file__).read_bytes()}

    def fetch(identities):
        api = TdxHq_API()
        try:
            if not api.connect(DEFAULT_TDX_HOST, 7709, time_out=5):
                raise ValueError('TDX connection unavailable')
            result = {}
            for market, code in identities:
                row = api.get_finance_info(1 if market == 'SH' else 0, code)
                result[market + '.' + code] = row
                if not isinstance(row, dict) or row.get('code') != code:
                    raise ValueError('Native identity mismatch: ' + market + '.' + code)
            return result
        finally:
            api.disconnect()

    with daily_run_lock(), writer_lock():
        capture(MinuteDB(load_auth()), fetch, args.audit,
                CONTROL / 'finance-review' / 'evidence', code_files)


if __name__ == '__main__':
    main()
