"""Resolve or reopen one evidence-backed historical weight review flag."""
import argparse
import copy
import hashlib
import json
import os
from pathlib import Path
import tempfile

from audit_official_weight_source import FIELDS
from hikyuu_clickhouse_auth import load_auth
from hikyuu_daily_incremental import CONTROL, durable_json
from import_first_minute_day import MinuteDB
from reviewed_weight_rules import correct
from run_hikyuu_daily_incremental import daily_run_lock
from sync_hikyuu_daily_reference_updates import writer_lock
import weight_review_ledger as ledger

ROOT = CONTROL / 'weight-review' / 'resolutions-600861'
REPAIR = CONTROL / 'reviewed-suogu-600861' / 'plan_glodszd5'
REHEARSAL = Path('/data/projects/test_home/data-platform-weight-evidence-c63ca716/'
                 'artifacts/historical/hikyuu/terminal_acceptance/roundtrip_03p7kr80/report.json')
IDENTITY = 'SH.600861.20060609'
HISTORICAL_RULE_SHA = '7b94488ca60999e53f0efe553648e961cf4dda502e63452039a4569caefedc05'
KEY = ['SH', '600861', 20060609]
OLD = dict(zip(FIELDS, [*KEY, 0, 0, 0, 0, 0, 31680.490234375, 16731, .6269999742507935]))
NEW = dict(OLD, suogu=0)
PRODUCTION_CODE = Path('/data/projects/test_home/data-platform/historical/hikyuu/migration')
DEPENDENCIES = ('run_hikyuu_daily_incremental.py', 'sync_hikyuu_daily_reference_updates.py',
                'hikyuu_daily_incremental.py', 'probe_qmt_920680.py',
                'hikyuu_clickhouse_auth.py', 'import_first_minute_day.py',
                'import_first_daily_batch.py', 'reviewed_weight_rules.py')


def sha(payload):
    return hashlib.sha256(payload).hexdigest()


def runtime_hashes():
    """Do not use stale lock, path, database or correction implementations."""
    local = Path(__file__).resolve().parent
    result = {}
    for name in DEPENDENCIES:
        current = sha((PRODUCTION_CODE / name).read_bytes())
        if sha((local / name).read_bytes()) != current:
            raise ValueError('Isolated and production safety code differ: ' + name)
        result[name] = current
    return result


def evidence():
    plan_raw = (REPAIR / 'plan.json').read_bytes()
    receipt_raw = (REPAIR / 'report.json').read_bytes()
    attempt_raw = (REPAIR / 'apply-attempt.json').read_bytes()
    rehearsal_raw = REHEARSAL.read_bytes()
    plan, receipt, attempt, rehearsal = map(json.loads, (plan_raw, receipt_raw, attempt_raw, rehearsal_raw))
    result = rehearsal.get('reform') or {}
    if (plan.get('status') != 'PREPARED_NO_WRITES' or plan.get('production_writes') is not False
            or plan.get('plan_directory') != str(REPAIR) or plan.get('before') != OLD or plan.get('after') != NEW
            or plan.get('rule_sha256') != HISTORICAL_RULE_SHA or correct(OLD) != NEW or correct(NEW) != NEW
            or plan.get('before_sha256') != sha((REPAIR / 'before.jsonl').read_bytes())
            or plan.get('evidence_sha256') != sha(rehearsal_raw)):
        raise ValueError('Repair plan, backup, rule or rehearsal hash differs')
    if (receipt != attempt or receipt.get('status') != 'VERIFIED'
            or receipt.get('plan_directory') != str(REPAIR) or receipt.get('restore') is not False
            or receipt.get('production_writes') is not True or receipt.get('changed_rows') != 1
            or receipt.get('other_weight_rows_and_fields_unchanged') is not True
            or not isinstance(receipt.get('query_ids'), list) or len(receipt['query_ids']) != 1):
        raise ValueError('Repair receipt is incomplete or changed')
    if (rehearsal.get('status') != 'REFORM_PATCH_REHEARSED'
            or rehearsal.get('production_writes') is not False or rehearsal.get('scratch_removed') is not True
            or not all(result.get(k) is True for k in
                       ('patched_event_matches', 'raw_roundtrip_passed', 'other_weight_fields_preserved'))
            or result.get('change', {}).get('before') != OLD or result.get('change', {}).get('after') != NEW):
        raise ValueError('Rehearsal evidence incomplete')
    return dict(repair_plan_sha256=sha(plan_raw), repair_receipt_sha256=sha(receipt_raw),
                rehearsal_sha256=sha(rehearsal_raw), rule_sha256=plan['rule_sha256'])


def live_row(db):
    rows = db.rows('SELECT ' + ','.join(FIELDS) + " FROM hku_base.stkweight "
                   "WHERE market='SH' AND code='600861' AND date=20060609")
    if rows != [NEW]:
        raise ValueError('Live 600861 weight is not exactly the verified repair')
    return rows[0]


def prepare(db):
    runtime = runtime_hashes()
    proof = evidence()
    live_row(db)
    state = ledger.load()
    entry = state['legacy_suogu'].get(IDENTITY)
    if (not isinstance(entry, dict) or entry.get('key') != KEY
            or entry.get('status') != 'ADJUSTMENT_REQUIRES_REVIEW'
            or entry.get('latest_row') != OLD or entry.get('reopened_at')
            or entry.get('resolution_rollback')):
        raise ValueError('Historical review flag differs from expected precondition')
    backup = ledger.PATH.read_bytes()
    if ledger.load() != state or live_row(db) != NEW:
        raise ValueError('Ledger or live weight changed during preflight')
    ROOT.mkdir(parents=True, exist_ok=True)
    folder = Path(tempfile.mkdtemp(prefix='plan_', dir=ROOT)).resolve()
    with (folder / 'ledger-before.json').open('wb') as stream:
        stream.write(backup)
        stream.flush()
        os.fsync(stream.fileno())
    plan = dict(status='RESOLUTION_PREPARED_NO_WRITES', production_writes=False,
                plan_directory=str(folder), identity=IDENTITY, before=entry,
                ledger_sha256=ledger.digest(state), ledger_backup_sha256=sha(backup), proof=proof,
                runtime_hashes=runtime)
    durable_json(folder / 'plan.json', plan)
    return dict(status=plan['status'], production_writes=False, ledger_writes=False,
                identity=IDENTITY, evidence=proof, plan_directory=str(folder))


def read_plan(directory):
    folder = Path(directory).resolve(strict=True)
    if not folder.is_relative_to(ROOT.resolve()):
        raise ValueError('Resolution plan is outside its review root')
    raw = (folder / 'plan.json').read_bytes()
    plan = json.loads(raw)
    backup = (folder / 'ledger-before.json').read_bytes()
    envelope = json.loads(backup)
    if (plan.get('status') != 'RESOLUTION_PREPARED_NO_WRITES'
            or plan.get('production_writes') is not False or plan.get('plan_directory') != str(folder)
            or plan.get('identity') != IDENTITY or plan.get('ledger_backup_sha256') != sha(backup)
            or plan.get('ledger_sha256') != ledger.digest(envelope['data'])
            or envelope.get('sha256') != ledger.digest(envelope['data'])
            or envelope['data']['legacy_suogu'].get(IDENTITY) != plan.get('before')
            or plan.get('proof') != evidence()):
        raise ValueError('Resolution plan, ledger backup or evidence changed')
    return folder, plan, sha(raw)


def apply(db, directory, *, rollback=False):
    runtime = runtime_hashes()
    folder, plan, plan_sha = read_plan(directory)
    planned_runtime = plan.get('runtime_hashes')
    if runtime != planned_runtime:
        # An old, already-applied resolution may be reopened after adding an
        # unrelated reviewed rule, but no other safety dependency may change.
        compatible_rollback = (rollback and isinstance(planned_runtime, dict)
            and set(runtime) == set(planned_runtime)
            and planned_runtime.get('reviewed_weight_rules.py') == HISTORICAL_RULE_SHA
            and all(runtime[k] == planned_runtime[k] for k in runtime if k != 'reviewed_weight_rules.py')
            and correct(OLD) == NEW and correct(NEW) == NEW)
        if not compatible_rollback:
            raise ValueError('Production safety code changed since preflight')
    live_row(db)
    marker = folder / ('rollback-attempt.json' if rollback else 'apply-attempt.json')
    if marker.exists():
        raise ValueError('Resolution attempt exists; inspect receipt before retry')
    state = ledger.load()
    entry = state['legacy_suogu'].get(IDENTITY)
    if rollback:
        receipt = json.loads((folder / 'report.json').read_text(encoding='utf-8'))
        if (receipt.get('status') != 'RESOLUTION_VERIFIED' or receipt.get('plan_sha256') != plan_sha
                or not ledger.resolved_legacy(entry or {})
                or entry['resolution']['resolution_id'] != folder.name
                or entry['resolution']['resolution_plan_sha256'] != plan_sha):
            raise ValueError('Resolved entry or receipt changed; cannot roll back')
    elif ledger.digest(state) != plan['ledger_sha256'] or entry != plan['before']:
        raise ValueError('Review ledger changed since preflight; prepare a new plan')
    desired = copy.deepcopy(state)
    target = desired['legacy_suogu'][IDENTITY]
    if rollback:
        target.update(status='ADJUSTMENT_REQUIRES_REVIEW',
                      resolution_rollback=dict(at=ledger.now(), resolution_id=folder.name))
    else:
        target.update(status='RESOLVED_REVIEWED', resolution=dict(
            status='VERIFIED', resolution_id=folder.name, resolved_at=ledger.now(),
            resolution_plan_sha256=plan_sha,
            repair_receipt_sha256=plan['proof']['repair_receipt_sha256'],
            repair_plan_sha256=plan['proof']['repair_plan_sha256'],
            rehearsal_sha256=plan['proof']['rehearsal_sha256']))
        if not ledger.resolved_legacy(target):
            raise ValueError('Invalid resolution metadata')
    if runtime_hashes() != runtime:
        raise ValueError('Production safety code changed before ledger write')
    durable_json(marker, dict(status='PENDING_DO_NOT_RERUN', plan_sha256=plan_sha, rollback=rollback))
    ledger.save(desired)
    if ledger.load() != desired or live_row(db) != NEW:
        raise ValueError('Ledger or live weight verification failed; inspect attempt')
    result = dict(status='REOPENED_REQUIRES_REVIEW' if rollback else 'RESOLUTION_VERIFIED',
                  database_writes=False, ledger_writes=True, identity=IDENTITY,
                  plan_sha256=plan_sha, other_ledger_entries_unchanged=True,
                  full_adjustment_acceptance=False, plan_directory=str(folder))
    durable_json(marker, result)
    durable_json(folder / ('rollback-report.json' if rollback else 'report.json'), result)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--mode', choices=('prepare', 'apply', 'rollback'), default='prepare')
    parser.add_argument('--plan', type=Path)
    args = parser.parse_args()
    if os.name != 'posix' or os.geteuid() != 0:
        raise RuntimeError('Run with sudo on Linux')
    if args.mode != 'prepare' and args.plan is None:
        parser.error('--plan required for apply/rollback')
    auth = load_auth()
    try:
        with daily_run_lock(), writer_lock():
            db = MinuteDB(auth)
            result = prepare(db) if args.mode == 'prepare' else apply(db, args.plan, rollback=args.mode == 'rollback')
        print(json.dumps(result, ensure_ascii=False))
        return 0
    except Exception as exc:
        print(json.dumps(dict(status='RESOLUTION_STOPPED_REVIEW_REQUIRED',
            error=str(exc).replace(auth['pwd'], '[REDACTED]'),
            database_writes=False, ledger_writes='Inspect attempt and ledger'), ensure_ascii=False))
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
