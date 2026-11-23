"""Prepare/apply/restore two reviewed suogu corrections, with full-table verification."""
import argparse
from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import tempfile
import uuid

from audit_official_weight_source import FIELDS, target_rows, jsonl
from hikyuu_clickhouse_auth import load_auth
from hikyuu_daily_incremental import CONTROL, durable_json
from hikyuu_daily_recovery import assert_no_unresolved_writes
from import_first_minute_day import MinuteDB
from run_hikyuu_daily_incremental import daily_run_lock
from sync_hikyuu_daily_reference_updates import table_metadata, writer_lock
from reviewed_weight_rules import RULES, correct, rule_hash, assert_repair_clear

ROOT = CONTROL / 'reviewed-suogu-repairs'
STATE = CONTROL / 'reviewed-weight-repair-state.json'
EVIDENCE = {
    ('SH', '600894', 20060417): 'roundtrip_k6sp3ao7',
    ('SZ', '000523', 20051230): 'roundtrip_5meadx1t',
}


def snapshot(db):
    return {key: row for market in ('BJ', 'SH', 'SZ') for key, row in target_rows(db, market).items()}


def prepare(db):
    assert_repair_clear(CONTROL)
    assert_no_unresolved_writes(CONTROL)
    metadata = table_metadata(db)
    before = snapshot(db)
    changes = []
    evidence_root = Path(__file__).resolve().parents[3] / 'artifacts/historical/hikyuu/terminal_acceptance'
    for key, name in EVIDENCE.items():
        path = evidence_root / name / 'report.json'
        payload = path.read_bytes()
        report = json.loads(payload)
        if (report.get('status') != 'REFORM_PATCH_REHEARSED' or report.get('production_writes') is not False
                or report.get('scratch_removed') is not True):
            raise ValueError('Rehearsal receipt is not eligible: ' + name)
        result = report['reform']
        if not all(result.get(k) is True for k in ('patched_event_matches', 'raw_roundtrip_passed', 'other_weight_fields_preserved')):
            raise ValueError('Rehearsal verification incomplete')
        original = result['change']['before']
        if (original['market'], original['code'], int(original['date'])) != key:
            raise ValueError('Wrong rehearsal identity')
        desired = correct(original)
        if desired != result['change']['after'] or original == desired:
            raise ValueError('Rehearsal does not match current rule')
        if before.get(key) not in (original, desired):
            raise ValueError('Live target differs from reviewed row: ' + str(key))
        changes.append(dict(before=before[key], after=desired, evidence=str(path),
                            evidence_sha256=hashlib.sha256(payload).hexdigest()))
    ROOT.mkdir(parents=True, exist_ok=True)
    folder = Path(tempfile.mkdtemp(prefix='plan_', dir=ROOT))
    payload = jsonl([before[k] for k in sorted(before)])
    with (folder / 'before.jsonl').open('wb') as stream:
        stream.write(payload)
        stream.flush()
        os.fsync(stream.fileno())
    plan = dict(status='PREPARED_NO_WRITES', production_writes=False, rule_sha256=rule_hash(),
                metadata=metadata, before_sha256=hashlib.sha256(payload).hexdigest(),
                before_rows=len(before), changes=changes, plan_directory=str(folder))
    durable_json(folder / 'plan.json', plan)
    pending = [dict(row=before[key], review_status='UNREVIEWED_NO_AUTOMATIC_CORRECTION')
               for key in sorted(before) if key not in RULES and float(before[key]['suogu']) != 0]
    durable_json(folder / 'remaining-suogu-review.json', pending)
    summary = dict(rows=len(pending), symbols=len({(x['row']['market'], x['row']['code']) for x in pending}),
                   years=dict(sorted(Counter(str(x['row']['date'])[:4] for x in pending).items())))
    durable_json(folder / 'remaining-suogu-summary.json', summary)
    return dict(status=plan['status'], production_writes=False,
                changes_required=sum(r['before'] != r['after'] for r in changes),
                backed_up_rows=len(before), unresolved_suogu=summary, plan_directory=str(folder))


def read_plan(folder):
    folder = Path(folder).resolve(strict=True)
    if not folder.is_relative_to(ROOT.resolve()):
        raise ValueError('Plan outside reviewed repair root')
    plan = json.loads((folder / 'plan.json').read_text())
    if plan['rule_sha256'] != rule_hash() or plan['plan_directory'] != str(folder):
        raise ValueError('Plan/rule identity changed')
    payload = (folder / 'before.jsonl').read_bytes()
    if hashlib.sha256(payload).hexdigest() != plan['before_sha256']:
        raise ValueError('Backup hash changed')
    rows = [json.loads(line) for line in payload.splitlines()]
    before = {(r['market'], r['code'], int(r['date'])): r for r in rows}
    if len(before) != len(rows) or len(rows) != plan['before_rows']:
        raise ValueError('Invalid backup keys/count')
    if len(plan['changes']) != 2:
        raise ValueError('Unexpected change count')
    keys = set()
    for item in plan['changes']:
        row = item['before']
        key = row['market'], row['code'], int(row['date'])
        keys.add(key)
        if key not in RULES or before.get(key) != row or correct(row) != item['after']:
            raise ValueError('Plan change differs from reviewed rules/backup')
        if hashlib.sha256(Path(item['evidence']).read_bytes()).hexdigest() != item['evidence_sha256']:
            raise ValueError('Rehearsal evidence changed')
    if keys != set(RULES):
        raise ValueError('Unexpected repair identities')
    return folder, plan, before


def apply(db, folder, restore=False):
    folder, plan, backup = read_plan(folder)
    assert_no_unresolved_writes(CONTROL)
    metadata = table_metadata(db)
    if metadata != plan['metadata']:
        raise ValueError('Reference table identity/schema changed')
    marker = folder / ('restore-attempt.json' if restore else 'apply-attempt.json')
    if marker.exists():
        raise ValueError('Attempt already exists; inspect receipt, do not blindly rerun')
    if restore:
        if not (folder / 'apply-attempt.json').exists():
            raise ValueError('No repair attempt to restore')
        if STATE.exists() and json.loads(STATE.read_text()).get('plan_directory') != str(folder):
            raise ValueError('Another repair owns the recovery state')
    else:
        assert_repair_clear(CONTROL)
    before = snapshot(db)
    if not restore and before != backup:
        raise ValueError('Weight table changed since prepare; create a fresh plan')
    desired = dict(before)
    targets = []
    for item in plan['changes']:
        row = item['before']
        key = row['market'], row['code'], int(row['date'])
        if before.get(key) not in (item['before'], item['after']):
            raise ValueError('Live row changed; refusing to overwrite')
        target = item['before'] if restore else item['after']
        desired[key] = target
        if before[key] != target:
            targets.append((before[key], target))
    # Preserve rollback-start state as well, so later unrelated updates are retained.
    durable_json(folder / ('restore-start.json' if restore else 'apply-start.json'),
                 dict(targets=[r for r, _ in targets], rule_sha256=rule_hash()))
    receipt = dict(status='PENDING', plan_directory=str(folder), restore=restore, query_ids=[])
    durable_json(STATE, receipt)
    durable_json(marker, receipt)
    for old, new in targets:
        query_id = 'reviewed-suogu-' + uuid.uuid4().hex
        receipt['query_ids'].append(query_id)
        durable_json(marker, receipt)
        sql = ("ALTER TABLE hku_base.stkweight UPDATE suogu=" + repr(float(new['suogu']))
               + " WHERE market='" + old['market'] + "' AND code='" + old['code']
               + "' AND date=" + str(int(old['date'])) + ' AND suogu=' + repr(float(old['suogu']))
               + ' SETTINGS mutations_sync=2')
        db.request(sql, write=True, query_id=query_id)
    if snapshot(db) != desired or table_metadata(db) != metadata:
        raise ValueError('Final full-table verification failed; repair state remains blocked')
    receipt.update(status='RESTORED_REQUIRES_REVIEW' if restore else 'VERIFIED',
                   production_writes=bool(targets), changed_rows=len(targets),
                   other_weight_rows_and_fields_unchanged=True)
    durable_json(marker, receipt)
    durable_json(STATE, receipt)
    durable_json(folder / ('restore-report.json' if restore else 'apply-report.json'), receipt)
    return receipt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--mode', choices=('prepare', 'apply', 'restore'), default='prepare')
    parser.add_argument('--plan', type=Path)
    args = parser.parse_args()
    if os.name != 'posix' or os.geteuid() != 0:
        raise RuntimeError('Run with sudo on Linux')
    if args.mode != 'prepare' and args.plan is None:
        parser.error('--plan required for apply/restore')
    auth = load_auth()
    try:
        with daily_run_lock(), writer_lock():
            db = MinuteDB(auth)
            result = prepare(db) if args.mode == 'prepare' else apply(db, args.plan, args.mode == 'restore')
        print(json.dumps(result, ensure_ascii=False))
        return 0
    except Exception as exc:
        print(json.dumps(dict(status='REPAIR_STOPPED_REVIEW_REQUIRED', error=str(exc).replace(auth['pwd'], '[REDACTED]'),
                              production_writes='Inspect repair state/attempt receipt', state=str(STATE)), ensure_ascii=False))
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
