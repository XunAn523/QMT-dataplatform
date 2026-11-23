"""Read-only per-symbol weight reconciliation evidence; never a publish approval."""
import argparse
import datetime as dt
import hashlib
import json
import math
from pathlib import Path
import re
import tempfile

from audit_official_weight_source import FIELDS, compare, fingerprint, target_rows, jsonl
from hikyuu_clickhouse_auth import load_auth
from hikyuu_daily_incremental import durable_json
from import_first_minute_day import MinuteDB
from reviewed_weight_rules import correct, require_effective, rule_hash
from sync_hikyuu_daily_reference_updates import checked_file, load_audit_report, WEIGHT_SHA256

PRICE_FIELDS = ('countAsGift', 'countForSell', 'priceForSell', 'bonus', 'countOfIncreasement', 'suogu')
POLICY_VERSION = '20261031-readonly-classification-v1'


def keyed(rows, market):
    result = {}
    for row in rows:
        if set(row) != set(FIELDS):
            raise ValueError('Unexpected weight fields')
        key = row['market'], row['code'], row['date']
        if (key[0] != market or not isinstance(key[1], str)
                or not re.fullmatch(r'[0-9]{6}', key[1])
                or type(key[2]) is not int):
            raise ValueError('Invalid weight identity')
        dt.datetime.strptime(str(key[2]), '%Y%m%d')
        if key in result:
            raise ValueError('Duplicate weight identity')
        if any(type(row[f]) not in (int, float) or not math.isfinite(row[f]) for f in FIELDS[3:]):
            raise ValueError('Invalid weight value')
        result[key] = row
    return result


def pure_capital(row):
    return all(row[f] == 0 for f in PRICE_FIELDS)


def classify(source, target):
    missing = sorted(source.keys() - target.keys())
    extra = sorted(target.keys() - source.keys())
    changed = sorted(k for k in source.keys() & target.keys() if source[k] != target[k])
    events = []
    held = set()
    for key in extra:
        old = target[key]
        replacements = [k for k in missing if k[:2] == key[:2]
                        and all(source[k][f] == old[f] for f in FIELDS[3:])]
        reverse_count = (sum(k[:2] == key[:2] and all(target[k][f] == old[f] for f in FIELDS[3:])
                             for k in extra))
        reason = ('CAPITAL_DATE_MOVE_CANDIDATE' if pure_capital(old)
                  and len(replacements) == 1 and reverse_count == 1 else 'SOURCE_RECORD_DISAPPEARED')
        events.append(dict(reason=reason, key=list(key), before=old,
                           replacements=[source[k] for k in replacements]))
        held.add(key[:2])
    eligible = []
    for key in missing + changed:
        row = source[key]
        old = target.get(key)
        reason = None
        try:
            require_effective(row, delta=True)
        except ValueError:
            reason = 'UNREVIEWED_CORRECTION_OR_SUOGU'
        if any(row[f] < 0 for f in FIELDS[3:]) or row['freeCount'] > row['totalCount']:
            reason = 'INVALID_CAPITAL_OR_NEGATIVE_VALUE'
        if old and any(row[f] != old[f] for f in PRICE_FIELDS):
            reason = 'PRICE_ACTION_CHANGED'
        if reason:
            held.add(key[:2])
        else:
            eligible.append(key)
        events.append(dict(reason=reason or ('NEW_RECORD_CANDIDATE' if old is None else 'CAPITAL_UPDATE_CANDIDATE'),
                           key=list(key), before=old, after=row))
    candidates = [k for k in eligible if k[:2] not in held]
    for event in events:
        event['symbol_held'] = tuple(event['key'][:2]) in held
    return dict(policy_version=POLICY_VERSION, publish_approved=False,
                held_symbols=[list(k) for k in sorted(held)],
                candidate_keys=[list(k) for k in sorted(candidates)], events=events,
                missing_rows=len(missing), extra_rows=len(extra), changed_rows=len(changed))


def inspect(db, directory):
    report = load_audit_report(directory)
    market = report['market']
    if (market not in ('SH', 'SZ', 'BJ') or report.get('production_writes') is not False
            or report.get('status') not in ('SOURCE_TARGET_GAP_REVIEW_REQUIRED', 'EXACT_SOURCE_TARGET_MATCH_NO_WRITES')
            or report.get('official_module_sha256') != WEIGHT_SHA256
            or report.get('weight_rule_sha256') != rule_hash()):
        raise ValueError('Audit or reviewed rule version is not eligible')
    source_rows = checked_file(report['source_file'], report['source_sha256'], report['source_rows'])
    raw = checked_file(report['raw_source_file'], report['raw_source_sha256'], report['source_rows'])
    if [correct(r) for r in raw] != source_rows:
        raise ValueError('Source is not raw data plus reviewed rules')
    source = keyed(source_rows, market)
    before = fingerprint(db, market)
    target = keyed(list(target_rows(db, market).values()), market)
    if (before != report['target_fingerprint'] or fingerprint(db, market) != before
            or len(target) != int(before['rows'])):
        raise ValueError('Target changed or duplicate identities detected; rerun source audit')
    difference = compare(source, target)
    if any(difference[f] != report[f] for f in ('source_rows', 'target_rows', 'missing_target_rows', 'extra_target_rows', 'changed_value_rows')):
        raise ValueError('Difference counts no longer match audit')
    result = classify(source, target)
    output = Path(tempfile.mkdtemp(prefix='classification_', dir=Path(directory)))
    payload = jsonl([target[k] for k in sorted(target)])
    (output / 'target-snapshot.jsonl').write_bytes(payload)
    result.update(status='WEIGHT_CHANGES_CLASSIFIED_NOT_APPROVED', production_writes=False,
                  audit_directory=str(directory), report_directory=str(output),
                  source_sha256=report['source_sha256'], target_sha256=hashlib.sha256(payload).hexdigest(),
                  weight_rule_version=report['weight_rule_version'],
                  limitations=['Single source observation; disappearance and date moves remain held',
                               'Candidates are not approved until source completeness and stability checks pass'])
    durable_json(output / 'report.json', result)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--audit', type=Path, required=True)
    args = parser.parse_args()
    result = inspect(MinuteDB(load_auth()), args.audit.resolve())
    print(json.dumps(dict(status=result['status'], production_writes=False,
                          held_symbols=result['held_symbols'], candidate_rows=len(result['candidate_keys']),
                          missing_rows=result['missing_rows'], extra_rows=result['extra_rows'],
                          changed_rows=result['changed_rows'], report_directory=result['report_directory']), ensure_ascii=False))
    examples = [e for e in result['events'] if e['reason'] in
                ('SOURCE_RECORD_DISAPPEARED', 'CAPITAL_DATE_MOVE_CANDIDATE')]
    for event in examples[:3]:
        print(json.dumps(event, ensure_ascii=False))


if __name__ == '__main__':
    main()
