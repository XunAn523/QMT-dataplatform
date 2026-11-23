"""Pin and publish reviewed daily weight/current-finance source differences."""
import argparse
from contextlib import contextmanager
import datetime as dt
import hashlib
import json
import math
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time
import uuid

from audit_official_current_finance_live import (
    compare_source as compare_finance, desired_target,
    jsonl as finance_jsonl, valid_date)
from collect_official_current_finance import (
    DEFAULT_TDX_HOST as FINANCE_TDX_HOST,
    OFFICIAL_SHA256 as FINANCE_SHA256)
from audit_official_weight_source import (
    DEFAULT_TDX_HOST, FIELDS as WEIGHT_FIELDS, OFFICIAL_SHA256 as WEIGHT_SHA256,
    compare as compare_weights, fingerprint as weight_fingerprint,
    target_rows as weight_target_rows)
from hikyuu_daily_incremental import BASE, CONTROL, durable_json, sha256_bytes
from hikyuu_daily_recovery import assert_no_unresolved_writes
from import_current_finance import COLUMNS_SQL, TARGET_SQL
from import_first_minute_day import MinuteDB
from prepare_hikyuu_daily_incremental import run_metadata_audit
from probe_qmt_920680 import READER
from reviewed_weight_rules import require_effective, correct, rule_hash, assert_repair_clear
import weight_review_ledger as review_ledger
import weight_review_scopes as review_scopes


ROOT = CONTROL / 'reference-updates'
MARKETS = ('BJ', 'SH', 'SZ')


@contextmanager
def writer_lock():
    """Serialize reference preflight/publish pairs across all entry points."""
    if os.name != 'posix':
        raise RuntimeError('Reference publishing requires Linux flock')
    ROOT.mkdir(parents=True, exist_ok=True)
    import fcntl
    with (ROOT / 'writer.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def checked_file(path, digest, expected_rows):
    path = Path(path).resolve()
    if not path.is_relative_to(BASE.resolve()):
        raise ValueError('Reference candidate is outside the migration evidence directory')
    payload = path.read_bytes()
    if hashlib.sha256(payload).hexdigest() != digest:
        raise ValueError('Reference candidate SHA256 changed: ' + path.name)
    rows = [json.loads(line) for line in payload.splitlines()]
    if len(rows) != int(expected_rows):
        raise ValueError('Reference candidate row count changed: ' + path.name)
    return rows


def load_audit_report(directory):
    directory = Path(directory).resolve()
    if not directory.is_relative_to(BASE.resolve()):
        raise ValueError('Reference audit is outside the migration evidence directory')
    report = json.loads((directory / 'report.json').read_text(encoding='utf-8'))
    if report.get('report_directory') != str(directory):
        raise ValueError('Reference audit directory receipt mismatch')
    return report


def table_metadata(db):
    rows = db.rows(
        "SELECT name,uuid,engine,create_table_query FROM system.tables "
        "WHERE database='hku_base' AND name IN ('stkweight','stkfinance') ORDER BY name")
    result = {row['name']: row for row in rows}
    if set(result) != {'stkfinance', 'stkweight'}:
        raise ValueError('Reference target table set changed')
    if any(row['engine'] != 'MergeTree' for row in result.values()):
        raise ValueError('Reference target table engine changed')
    pending = db.rows(
        "SELECT `table` FROM system.mutations WHERE database='hku_base' "
        "AND `table` IN ('stkweight','stkfinance') AND NOT is_done")
    if pending:
        raise ValueError('Pending reference-table mutation')
    return result


def validate_weight_report(report, *, isolate=False):
    market = report.get('market')
    partial = report.get('status') == 'WEIGHT_PARTIAL_SOURCE_FAILURES_NO_WRITES'
    if (market not in MARKETS
            or report.get('status') not in {
                'EXACT_SOURCE_TARGET_MATCH_NO_WRITES',
                'SOURCE_TARGET_GAP_REVIEW_REQUIRED',
                'WEIGHT_PARTIAL_SOURCE_FAILURES_NO_WRITES'}
            or (partial and not isolate)
            or report.get('official_module_sha256') != WEIGHT_SHA256
            or report.get('tdx_host') != DEFAULT_TDX_HOST
            or int(report.get('tdx_port', -1)) != 7709
            or report.get('production_writes') is not False
            or int(report.get('extra_target_rows', -1)) < 0
            or (not isolate and int(report.get('extra_target_rows', -1)) != 0)
            or int(report.get('candidate_rows', -1))
               != int(report.get('missing_target_rows', -2))
            or int(report.get('changed_candidate_rows', -1))
               != int(report.get('changed_value_rows', -2))
            or int(report.get('source_rows', -1))
               != int(report.get('target_rows', -2))
                  + int(report.get('missing_target_rows', -3))
                  - int(report.get('extra_target_rows', -4))):
        details = {name: report.get(name) for name in (
            'market', 'status', 'source_rows', 'target_rows',
            'missing_target_rows', 'extra_target_rows', 'changed_value_rows',
            'candidate_rows', 'changed_candidate_rows', 'tdx_host', 'tdx_port',
            'official_module_sha256', 'production_writes')}
        details['extra_examples'] = report.get('extra_examples', [])[:3]
        error = ValueError('Official weight audit is not eligible for daily update: '
                           + json.dumps(details, ensure_ascii=False, separators=(',', ':')))
        error.report_directory = report.get('report_directory')
        raise error
    source = checked_file(report['source_file'], report['source_sha256'],
                          report['source_rows'])
    unavailable = weight_unavailable(report)
    if (bool(unavailable) != partial
            or any((row['market'], row['code']) in unavailable for row in source)):
        raise ValueError('Weight source failure evidence conflicts with captured rows')
    if report.get('weight_rule_sha256') != rule_hash():
        raise ValueError('Weight rule changed or old uncorrected audit; prepare a fresh plan')
    raw_source = checked_file(report['raw_source_file'], report['raw_source_sha256'], report['source_rows'])
    if [correct(row) for row in raw_source] != source:
        raise ValueError('Effective weights differ from raw source plus reviewed rules')
    missing = checked_file(report['candidate_file'], report['candidate_sha256'],
                           report['candidate_rows'])
    changed = checked_file(report['changed_candidate_file'],
                           report['changed_candidate_sha256'],
                           report['changed_candidate_rows'])
    for rows in (source, missing, changed):
        keys = []
        for row in rows:
            require_effective(row, delta=rows is not source and not isolate)
            if set(row) != set(WEIGHT_FIELDS):
                raise ValueError('Official weight candidate columns changed')
            key = (row['market'], row['code'], int(row['date']))
            try:
                dt.datetime.strptime(str(key[2]), '%Y%m%d')
            except ValueError as exc:
                raise ValueError('Invalid official weight candidate date') from exc
            if (key[0] != market or not re.fullmatch(r'[0-9]{6}', key[1])
                    or any(isinstance(row[field], bool)
                           or not isinstance(row[field], (int, float))
                           or not math.isfinite(float(row[field]))
                           for field in WEIGHT_FIELDS[3:])):
                raise ValueError('Invalid official weight candidate')
            keys.append(key)
        if keys != sorted(set(keys)):
            raise ValueError('Official weight candidates are not unique and sorted')
    source_by_key = {(row['market'], row['code'], int(row['date'])): row
                     for row in source}
    missing_keys = {(row['market'], row['code'], int(row['date'])) for row in missing}
    changed_keys = {(row['market'], row['code'], int(row['date'])) for row in changed}
    if (missing_keys & changed_keys
            or any(source_by_key.get(key) != row for key, row in
                   [((item['market'], item['code'], int(item['date'])), item)
                    for item in missing + changed])):
        raise ValueError('Weight delta is inconsistent with source snapshot')
    return source, missing, changed


def valid_source_failure(row, max_attempts):
    if not isinstance(row, dict) or type(row.get('attempts')) is not int:
        return False
    if row.get('error_type') == 'CIRCUIT_OPEN':
        return row['attempts'] == 0
    return (1 <= row['attempts'] <= max_attempts
            and row.get('error_type') in ('TimeoutError', 'ConnectionError',
                'ConnectionResetError', 'BrokenPipeError', 'ConnectionAbortedError',
                'ConnectionRefusedError'))


def weight_unavailable(report):
    failures = report.get('exhausted_source_failures', [])
    market = report.get('market')
    markets = {'SZ': 0, 'SH': 1, 'BJ': 2}
    if market not in markets or not isinstance(failures, list):
        raise ValueError('Invalid weight source failure evidence')
    identities = []
    for row in failures:
        if (not isinstance(row, dict) or type(row.get('requested_market')) is not int
                or row['requested_market'] != markets[market]
                or not isinstance(row.get('requested_code'), str)
                or not re.fullmatch(r'[0-9]{6}', row['requested_code'])
                or not valid_source_failure(row, 3)):
            raise ValueError('Invalid exhausted weight source identity')
        identities.append((market, row['requested_code']))
    if len(identities) != len(set(identities)):
        raise ValueError('Duplicate exhausted weight source identity')
    return set(identities)


def validate_finance_report(report, *, allow_partial=False):
    partial = report.get('status') == 'LIVE_PARTIAL_SOURCE_FAILURES_NO_WRITES'
    if (report.get('status') not in {
            'LIVE_SOURCE_TARGET_EXACT_COVERAGE_NO_WRITES',
            'LIVE_VALID_DATE_COVERAGE_VERIFIED_INVALID_DATE_HELD',
            'LIVE_SOURCE_TARGET_GAP_REVIEW_REQUIRED',
            'LIVE_PARTIAL_SOURCE_FAILURES_NO_WRITES'}
            or (partial and not allow_partial)
            or report.get('official_module_sha256') != FINANCE_SHA256
            or report.get('tdx_host') != FINANCE_TDX_HOST
            or int(report.get('tdx_port', -1)) != 7709
            or report.get('production_writes') is not False
            or int(report.get('held_identity_mismatch_rows', -1))
               != int(report.get('source_identity_mismatches', -2))
            or int(report.get('valid_delta_rows', -1))
               != int(report.get('missing_valid_date_rows', -2))
                  + int(report.get('changed_valid_date_rows', -3))
            or int(report.get('missing_valid_candidate_rows', -1))
               != int(report.get('missing_valid_date_rows', -2))
            or int(report.get('changed_valid_candidate_rows', -1))
               != int(report.get('changed_valid_date_rows', -2))):
        raise ValueError('Current-finance audit is not eligible for a pinned daily update')
    source = checked_file(report['source_file'], report['source_sha256'],
                          report['source_rows'])
    if not partial and (report.get('held_source_failures', 0) != 0
                        or report.get('source_failures', [])):
        raise ValueError('Complete finance source contains failure evidence')
    if partial:
        failures = report.get('source_failures')
        market_names = {0: 'SZ', 1: 'SH', 2: 'BJ'}
        if (not isinstance(failures, list) or not failures
                or report.get('held_source_failures') != len(failures)):
            raise ValueError('Partial finance source failure evidence is incomplete')
        identities = []
        for row in failures:
            if (not isinstance(row, dict) or type(row.get('requested_market')) is not int
                    or row['requested_market'] not in market_names
                    or not isinstance(row.get('requested_code'), str)
                    or not re.fullmatch(r'[0-9]{6}', row['requested_code'])
                    or not valid_source_failure(row, 5)):
                raise ValueError('Invalid partial finance source failure')
            identities.append((market_names[row['requested_market']], row['requested_code']))
        if (len(set(identities)) != len(identities)
                or set(identities) & {(row['market'], row['code']) for row in source}):
            raise ValueError('Partial finance source identities conflict')
    missing = checked_file(
        report['missing_valid_candidate_file'],
        report['missing_valid_candidate_sha256'],
        report['missing_valid_candidate_rows'])
    changed = checked_file(
        report['changed_valid_candidate_file'],
        report['changed_valid_candidate_sha256'],
        report['changed_valid_candidate_rows'])
    desired = checked_file(report['desired_target_file'],
                           report['desired_target_sha256'],
                           report['desired_target_rows'])
    columns = report.get('columns')
    if ((not source and not partial) or not isinstance(columns, list) or len(columns) != 37
            or len(set(columns)) != 37):
        raise ValueError('Current-finance source columns changed')
    expected = set(columns)
    for rows in (source, missing, changed, desired):
        if any(set(row) != expected for row in rows):
            raise ValueError('Current-finance candidate columns changed')
        keys = [(row['market'], row['code'], int(row['updated_date'])) for row in rows]
        if keys != sorted(set(keys)):
            raise ValueError('Current-finance candidates are not unique and sorted')
        for row in rows:
            if (not re.fullmatch(r'(BJ|SH|SZ)', row['market'])
                    or not re.fullmatch(r'[0-9]{6}', row['code'])
                    or any(isinstance(row[name], bool)
                           or not isinstance(row[name], (int, float))
                           or not math.isfinite(float(row[name]))
                           for name in columns[2:])):
                raise ValueError('Invalid current-finance candidate')
    source_by_key = {
        (row['market'], row['code'], int(row['updated_date'])): row for row in source}
    missing_keys = {
        (row['market'], row['code'], int(row['updated_date'])) for row in missing}
    changed_keys = {
        (row['market'], row['code'], int(row['updated_date'])) for row in changed}
    if (missing_keys & changed_keys
            or any(source_by_key.get(
                (row['market'], row['code'], int(row['updated_date']))) != row
                for row in missing + changed)):
        raise ValueError('Current-finance delta is inconsistent with source snapshot')
    return source, missing, changed, desired, columns


def finance_failures_hash(report):
    value = report.get('source_failures', [])
    if not isinstance(value, list):
        raise ValueError('Invalid finance source failure evidence')
    return hashlib.sha256(json.dumps(value, sort_keys=True, ensure_ascii=True,
                                     separators=(',', ':')).encode()).hexdigest()


def validate_finance_change_scope(source, target, changed, columns):
    """Classify exact live differences for reporting, without volume-based vetoes."""
    if 'gudongrenshu' not in columns or len(set(columns)) != len(columns):
        raise ValueError('Current-finance shareholder field is unavailable or ambiguous')
    key = lambda row: (row['market'], row['code'], int(row['updated_date']))
    source_map = {key(row): row for row in source}
    target_map = {key(row): row for row in target}
    changed_map = {key(row): row for row in changed}
    if (len(source_map) != len(source) or len(target_map) != len(target)
            or len(changed_map) != len(changed)):
        raise ValueError('Current-finance duplicate keys')
    expected = {k for k in source_map.keys() & target_map.keys()
                if valid_date(k[2]) and source_map[k] != target_map[k]}
    if set(changed_map) != expected or any(changed_map[k] != source_map[k] for k in expected):
        raise ValueError('Current-finance changed keys or source values differ')
    counts = {'shareholder_only': 0, 'other_fields': 0}
    for k in expected:
        fields = {name for name in columns if source_map[k][name] != target_map[k][name]}
        category = 'shareholder_only' if fields == {'gudongrenshu'} else 'other_fields'
        counts[category] += 1
    return counts


def isolated_weights(source, missing, changed, actual, persistent_holds=(), *, scoped=False, latest=False,
                     source_unavailable=()):
    from classify_weight_changes import classify
    source_map = {(r['market'], r['code'], int(r['date'])): r for r in source}
    unavailable = set(source_unavailable)
    comparable_actual = {key: row for key, row in actual.items() if key[:2] not in unavailable}
    result = classify(source_map, comparable_actual)
    if latest:
        inserts, updates = review_scopes.select_latest(source_map, missing, changed, comparable_actual, result)
        desired = dict(actual)
        for row in inserts + updates:
            desired[(row['market'], row['code'], int(row['date']))] = row
        return desired, inserts, updates, result
    if scoped:
        inserts, updates = review_scopes.select_scoped(source_map, missing, changed, comparable_actual, result, persistent_holds)
        desired = dict(actual)
        for row in inserts + updates:
            desired[(row['market'], row['code'], int(row['date']))] = row
        return desired, inserts, updates, result
    held = {tuple(k) for k in result['held_symbols']} | {tuple(k) for k in persistent_holds}
    result['held_symbols'] = [list(k) for k in sorted(held)]
    result['candidate_keys'] = [k for k in result['candidate_keys'] if tuple(k[:2]) not in held]
    for event in result['events']:
        event['symbol_held'] = tuple(event['key'][:2]) in held
    eligible = {tuple(k) for k in result['candidate_keys']}
    selected = [[r for r in rows if (r['market'], r['code'], int(r['date'])) in eligible]
                for rows in (missing, changed)]
    desired = dict(actual)
    for r in selected[0] + selected[1]:
        desired[(r['market'], r['code'], int(r['date']))] = r
    return desired, selected[0], selected[1], result


def preflight(db, *, isolate=False, scope='both'):
    if scope not in ('both', 'weight', 'finance') or (scope != 'both' and not isolate):
        raise ValueError('Invalid reference update scope')
    assert_repair_clear(CONTROL)
    ledger = review_ledger.load() if isolate and scope != 'finance' else None
    plans = ROOT / 'plans'
    plans.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='run_', dir=plans)).resolve()
    metadata = table_metadata(db)
    weights = {}
    total_missing = total_changed = 0
    changed_examples = []
    for market in MARKETS if scope != 'finance' else ():
        report = run_metadata_audit(
            output, 'weight-' + market.lower(), 'audit_official_weight_source.py',
            ['--market', market] + (['--isolate-source-failures'] if isolate else []),
            BASE / 'official_weight_source_audit',
            'run_' + market.lower() + '_*')
        validated = validate_weight_report(report, isolate=isolate)
        total_missing += int(report['missing_target_rows'])
        total_changed += int(report['changed_value_rows'])
        changed_examples.extend(
            dict(market=market, **item)
            for item in report.get('changed_value_examples', []))
        weights[market] = dict(
            report_directory=report['report_directory'],
            source_rows=int(report['source_rows']),
            source_file=report['source_file'], source_sha256=report['source_sha256'],
            missing_rows=int(report['candidate_rows']),
            missing_file=report['candidate_file'],
            missing_sha256=report['candidate_sha256'],
            changed_rows=int(report['changed_candidate_rows']),
            changed_file=report['changed_candidate_file'],
            changed_sha256=report['changed_candidate_sha256'],
            target_fingerprint=report['target_fingerprint'],
            unavailable=[list(key) for key in sorted(weight_unavailable(report))],
            failures_sha256=hashlib.sha256(json.dumps(
                report.get('exhausted_source_failures', []), sort_keys=True,
                ensure_ascii=True, separators=(',', ':')).encode()).hexdigest())
        if isolate:
            source, missing, changed = validated
            actual = weight_target_rows(db, market)
            if weight_fingerprint(db, market) != report['target_fingerprint']:
                raise ValueError('Weight target changed during isolation')
            _, _, _, classification = isolated_weights(source, missing, changed, actual,
                review_scopes.ledger_scopes(ledger, market), scoped=True, latest=True,
                source_unavailable=weight_unavailable(report))
            ledger = review_ledger.observe(ledger, classification, actual, report['report_directory'], review_ledger.now())
            review_ledger.save(ledger)
            weights[market]['classification'] = classification
            backup = output / ('weight-before-' + market + '.jsonl')
            payload = finance_jsonl([actual[k] for k in sorted(actual)])
            backup.write_bytes(payload)
            weights[market]['backup_file'] = str(backup)
            weights[market]['backup_sha256'] = hashlib.sha256(payload).hexdigest()
            weights[market]['backup_rows'] = len(actual)

    finance, finance_missing, finance_changed, desired, finance_columns = {}, [], [], [], []
    change_scope = {}
    if scope != 'weight':
        finance = run_metadata_audit(
            output, 'current-finance', 'audit_official_current_finance_live.py',
            ['--isolate-source-failures'] if isolate else [],
            BASE / 'official_current_finance_live_audit', 'run_*')
        (finance_source, finance_missing, finance_changed, desired,
         finance_columns) = (validate_finance_report(finance, allow_partial=True)
                             if isolate else validate_finance_report(finance))
        before_finance = db.rows(TARGET_SQL)
        before_payload = finance_jsonl(before_finance)
        finance_comparison = compare_finance(finance_source, before_finance)
        if (len(before_finance) != int(finance['target_rows'])
                or finance_comparison['missing_valid_date_rows'] != len(finance_missing)
                or finance_comparison['changed_valid_date_rows'] != len(finance_changed)
                or desired_target(finance_source, before_finance) != desired):
            raise ValueError('Current-finance target changed after source audit')
        backup_finance = output / 'finance-before.jsonl'
        backup_finance.write_bytes(before_payload)
        change_scope = validate_finance_change_scope(
            finance_source, before_finance, finance_changed, finance_columns)
    current_meta = table_metadata(db)
    if current_meta != metadata:
        raise ValueError('Reference table metadata changed during preflight')
    for market in MARKETS if scope != 'finance' else ():
        if weight_fingerprint(db, market) != weights[market]['target_fingerprint']:
            raise ValueError('Weight target changed during preflight: ' + market)

    plan = dict(
        schema_version=(6 if scope != 'both' else 5) if isolate else 1,
        weight_scope_policy_sha256=review_scopes.policy_hash() if isolate and scope != 'finance' else None,
        weight_review_ledger_sha256=review_ledger.digest(ledger) if isolate and scope != 'finance' else None,
        isolate_weights=isolate,
        status='HIKYUU_DAILY_REFERENCE_UPDATE_PREFLIGHT_VERIFIED_NO_WRITES',
        production_writes=False, report_directory=str(output),
        table_uuids={name: row['uuid'] for name, row in metadata.items()},
        weights=weights,
        finance=dict(
            report_directory=finance['report_directory'],
            source_rows=int(finance['source_rows']),
            source_file=finance['source_file'], source_sha256=finance['source_sha256'],
            missing_rows=len(finance_missing),
            missing_file=finance['missing_valid_candidate_file'],
            missing_sha256=finance['missing_valid_candidate_sha256'],
            changed_rows=len(finance_changed),
            changed_categories=change_scope,
            changed_file=finance['changed_valid_candidate_file'],
            changed_sha256=finance['changed_valid_candidate_sha256'],
            desired_rows=len(desired), desired_file=finance['desired_target_file'],
            desired_sha256=finance['desired_target_sha256'],
            backup_file=str(backup_finance),
            target_rows_before=len(before_finance),
            target_sha256_before=hashlib.sha256(before_payload).hexdigest(),
            held_invalid=int(finance['missing_invalid_date_rows'])
                         + int(finance['changed_invalid_date_rows']),
            held_identity_mismatches=int(finance['held_identity_mismatch_rows']),
            held_source_failures=int(finance.get('held_source_failures', 0)),
            source_failures_sha256=finance_failures_hash(finance)) if scope != 'weight' else None,
        total_weight_missing=total_missing,
        total_weight_changed=total_changed)
    if scope != 'both':
        plan['reference_scope'] = scope
    durable_json(output / 'plan.json', plan)
    digest = sha256_bytes((output / 'plan.json').read_bytes())
    report = dict(
        status=plan['status'], production_writes=False,
        weight_missing_rows=total_missing,
        weight_changed_rows=total_changed,
        weight_changed_examples=changed_examples[:3],
        weight_held_symbols=[s for v in weights.values()
                             for s in v.get('classification', {}).get('held_symbols', [])],
        weight_price_held_symbols=[s for v in weights.values()
                             for s in v.get('classification', {}).get('price_held_symbols', [])],
        weight_capital_held_symbols=[s for v in weights.values()
                             for s in v.get('classification', {}).get('capital_held_symbols', [])],
        weight_selected_rows=sum(len(v.get('classification', {}).get('candidate_keys', [])) for v in weights.values()),
        weight_held_source_failures=sum(len(v.get('unavailable', [])) for v in weights.values()),
        finance_missing_valid_rows=len(finance_missing),
        finance_missing_valid_examples=[dict(
            market=row['market'], code=row['code'],
            updated_date=int(row['updated_date'])) for row in finance_missing[:3]],
        finance_changed_valid_rows=len(finance_changed),
        finance_changed_categories=change_scope,
        finance_changed_valid_examples=finance.get(
            'changed_valid_value_examples', [])[:3],
        finance_held_invalid_rows=plan['finance']['held_invalid'] if plan['finance'] else 0,
        finance_held_source_failures=int(finance.get('held_source_failures', 0)),
        finance_held_identity_mismatches=plan['finance']['held_identity_mismatches'] if plan['finance'] else 0,
        plan_sha256=digest, report_directory=str(output))
    durable_json(output / 'report.json', report)
    return report


def load_plan(directory):
    directory = Path(directory).resolve()
    if not directory.is_relative_to((ROOT / 'plans').resolve()):
        raise ValueError('Reference update plan is outside the reviewed plan directory')
    raw = (directory / 'plan.json').read_bytes()
    plan = json.loads(raw)
    receipt = json.loads((directory / 'report.json').read_text(encoding='utf-8'))
    if (plan.get('schema_version') not in (1, 2, 3, 4, 5, 6)
            or bool(plan.get('isolate_weights')) != (plan.get('schema_version') in (2, 3, 4, 5, 6))
            or plan.get('status')
               != 'HIKYUU_DAILY_REFERENCE_UPDATE_PREFLIGHT_VERIFIED_NO_WRITES'
            or plan.get('report_directory') != str(directory)
            or receipt.get('plan_sha256') != sha256_bytes(raw)):
        raise ValueError('Reference update plan receipt mismatch')
    scope = plan.get('reference_scope', 'both')
    if ((plan['schema_version'] == 6 and scope not in ('weight', 'finance'))
            or (plan['schema_version'] != 6 and scope != 'both')
            or set(plan.get('weights', {})) != (set() if scope == 'finance' else set(MARKETS))
            or (plan.get('finance') is None) != (scope == 'weight')):
        raise ValueError('Reference update plan scope differs')
    for market in MARKETS if scope != 'finance' else ():
        value = plan['weights'][market]
        report = load_audit_report(value['report_directory'])
        validate_weight_report(report, isolate=plan.get('isolate_weights', False))
        if any(value[name] != expected for name, expected in (
                ('source_sha256', report['source_sha256']),
                ('missing_sha256', report['candidate_sha256']),
                ('changed_sha256', report['changed_candidate_sha256']))):
            raise ValueError('Pinned weight plan differs from audit: ' + market)
    if scope != 'weight':
        finance_report = load_audit_report(plan['finance']['report_directory'])
        if plan.get('isolate_weights'):
            validate_finance_report(finance_report, allow_partial=True)
        else:
            validate_finance_report(finance_report)
        if any(plan['finance'][name] != expected for name, expected in (
                ('source_sha256', finance_report['source_sha256']),
                ('missing_sha256', finance_report['missing_valid_candidate_sha256']),
                ('changed_sha256', finance_report['changed_valid_candidate_sha256']),
                ('desired_sha256', finance_report['desired_target_sha256']),
                ('source_rows', int(finance_report['source_rows'])),
                ('missing_rows', int(finance_report['missing_valid_candidate_rows'])),
                ('changed_rows', int(finance_report['changed_valid_candidate_rows'])),
                ('desired_rows', int(finance_report['desired_target_rows'])))):
            raise ValueError('Pinned current-finance plan differs from audit')
    return plan, receipt


def weight_update_sql(row):
    require_effective(row, delta=True)
    market, code, day = row['market'], row['code'], int(row['date'])
    if market not in MARKETS or not re.fullmatch(r'[0-9]{6}', code):
        raise ValueError('Unsafe weight update identity')
    assignments = []
    for field in WEIGHT_FIELDS[3:]:
        value = float(row[field])
        if not math.isfinite(value):
            raise ValueError('Unsafe weight update value')
        assignments.append(field + '=' + repr(value))
    return ("ALTER TABLE hku_base.stkweight UPDATE " + ','.join(assignments)
            + " WHERE market='" + market + "' AND code='" + code
            + "' AND date=" + str(day) + ' SETTINGS mutations_sync=2')


def finance_update_sql(row, columns):
    market, code, day = row['market'], row['code'], int(row['updated_date'])
    if (market not in MARKETS or not re.fullmatch(r'[0-9]{6}', code)
            or not valid_date(day) or columns[:3] != ['market', 'code', 'updated_date']
            or any(not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*', name)
                   for name in columns)):
        raise ValueError('Unsafe current-finance update identity or columns')
    assignments = []
    for field in columns[3:]:
        value = row[field]
        if (isinstance(value, bool) or not isinstance(value, (int, float))
                or not math.isfinite(float(value))):
            raise ValueError('Unsafe current-finance update value')
        assignments.append(field + '=' + repr(value))
    return ("ALTER TABLE hku_base.stkfinance UPDATE " + ','.join(assignments)
            + " WHERE market='" + market + "' AND code='" + code
            + "' AND updated_date=" + str(day) + ' SETTINGS mutations_sync=2')


def insert_json(db, table, columns, rows, query_id):
    if table not in {'stkweight', 'stkfinance'} or not rows:
        raise ValueError('Invalid reference insert request')
    if table == 'stkweight':
        for row in rows:
            require_effective(row, delta=True)
    payload = ('INSERT INTO hku_base.' + table + ' (' + ','.join(columns)
               + ') FORMAT JSONEachRow\n'
               + ''.join(json.dumps(row, ensure_ascii=False, allow_nan=False) + '\n'
                         for row in rows))
    db.request(payload, write=True, query_id=query_id)


def publish(db, plan_directory):
    assert_repair_clear(CONTROL)
    plan, receipt = load_plan(plan_directory)
    scope = plan.get('reference_scope', 'both')
    ledger = None
    if plan.get('isolate_weights') and scope != 'finance':
        ledger = review_ledger.load()
        if (plan.get('schema_version') not in (5, 6) or plan.get('weight_review_ledger_sha256') != review_ledger.digest(ledger)
                or plan.get('weight_scope_policy_sha256') != review_scopes.policy_hash()):
            raise ValueError('Persistent review ledger changed or old plan; prepare a fresh plan')
    plan_directory = Path(plan_directory).resolve()
    assert_no_unresolved_writes(ROOT.parent, reference_plan=plan_directory)
    attempt_path = plan_directory / 'publish-attempt.json'
    if attempt_path.exists():
        raise ValueError('Reference update publish was already attempted; do not rerun')
    metadata = table_metadata(db)
    if {name: row['uuid'] for name, row in metadata.items()} != plan['table_uuids']:
        raise ValueError('Reference target UUID changed since preflight')

    weight_data = {}
    for market in MARKETS if scope != 'finance' else ():
        value = plan['weights'][market]
        report = load_audit_report(value['report_directory'])
        source, missing, changed = validate_weight_report(report, isolate=plan.get('isolate_weights', False))
        unavailable = weight_unavailable(report)
        failure_hash = hashlib.sha256(json.dumps(
            report.get('exhausted_source_failures', []), sort_keys=True,
            ensure_ascii=True, separators=(',', ':')).encode()).hexdigest()
        if (value.get('unavailable', []) != [list(key) for key in sorted(unavailable)]
                or (value.get('failures_sha256') is not None
                    and value['failures_sha256'] != failure_hash)):
            raise ValueError('Weight source failure evidence changed since preflight')
        if weight_fingerprint(db, market) != value['target_fingerprint']:
            raise ValueError('Weight target changed since preflight: ' + market)
        actual = weight_target_rows(db, market)
        source_map = {(row['market'], row['code'], int(row['date'])): row for row in source}
        missing_keys = {(row['market'], row['code'], int(row['date'])) for row in missing}
        changed_keys = {(row['market'], row['code'], int(row['date'])) for row in changed}
        actual_missing = source_map.keys() - actual.keys()
        actual_changed = {
            key for key in source_map.keys() & actual.keys()
            if any(float(source_map[key][field]) != float(actual[key][field])
                   for field in WEIGHT_FIELDS[3:])}
        result = compare_weights(source_map, actual)
        if (actual_missing != missing_keys or actual_changed != changed_keys
                or result['missing_target_rows'] != len(missing)
                or result['changed_value_rows'] != len(changed)
                or (result['extra_target_rows'] and not plan.get('isolate_weights'))):
            raise ValueError('Weight delta changed since preflight: ' + market)
        if plan.get('isolate_weights'):
            backup = checked_file(value['backup_file'], value['backup_sha256'], value['backup_rows'])
            if backup != [actual[k] for k in sorted(actual)]:
                raise ValueError('Weight backup no longer matches target')
            source_map, missing, changed, classification = isolated_weights(source, missing, changed, actual,
                review_scopes.ledger_scopes(ledger, market), scoped=True, latest=True,
                source_unavailable=unavailable)
            if classification != value['classification']:
                raise ValueError('Weight isolation classification changed')
        weight_data[market] = (source_map, missing, changed)

    finance_missing, finance_changed, finance_columns, finance_desired = [], [], [], None
    if scope != 'weight':
        finance_report = load_audit_report(plan['finance']['report_directory'])
        (finance_source, finance_missing, finance_changed, finance_desired,
         finance_columns) = (validate_finance_report(finance_report, allow_partial=True)
                             if plan.get('isolate_weights') else validate_finance_report(finance_report))
        if int(finance_report.get('held_source_failures', 0)) != int(plan['finance'].get('held_source_failures', 0)):
            raise ValueError('Finance source failure count changed since preflight')
        if (plan['finance'].get('source_failures_sha256') is not None
                and finance_failures_hash(finance_report) != plan['finance']['source_failures_sha256']):
            raise ValueError('Finance source failure evidence changed since preflight')
        finance_before = db.rows(TARGET_SQL)
        if (len(finance_before) != plan['finance']['target_rows_before']
                or hashlib.sha256(finance_jsonl(finance_before)).hexdigest()
                   != plan['finance']['target_sha256_before']):
            raise ValueError('Current-finance target changed since preflight')
        if plan.get('schema_version') in (5, 6):
            backup = checked_file(plan['finance']['backup_file'], plan['finance']['target_sha256_before'],
                                  plan['finance']['target_rows_before'])
            if backup != finance_before:
                raise ValueError('Finance backup no longer matches target')
        comparison = compare_finance(finance_source, finance_before)
        source_by_key = {
            (row['market'], row['code'], int(row['updated_date'])): row
            for row in finance_source}
        target_by_key = {
            (row['market'], row['code'], int(row['updated_date'])): row
            for row in finance_before}
        expected_missing_keys = {
            (row['market'], row['code'], int(row['updated_date']))
            for row in finance_source
            if valid_date(int(row['updated_date']))} - {
            (row['market'], row['code'], int(row['updated_date']))
            for row in finance_before}
        expected_changed_keys = {
            key for key in source_by_key.keys() & target_by_key.keys()
            if valid_date(key[2]) and source_by_key[key] != target_by_key[key]}
        actual_missing_keys = {
            (row['market'], row['code'], int(row['updated_date']))
            for row in finance_missing}
        actual_changed_keys = {
            (row['market'], row['code'], int(row['updated_date']))
            for row in finance_changed}
        if (expected_missing_keys != actual_missing_keys
                or expected_changed_keys != actual_changed_keys
                or comparison['changed_valid_date_rows'] != len(finance_changed)
                or desired_target(finance_source, finance_before) != finance_desired):
            raise ValueError('Current-finance delta changed since preflight')
        change_scope = validate_finance_change_scope(
            finance_source, finance_before, finance_changed, finance_columns)
        if 'changed_categories' in plan['finance'] and change_scope != plan['finance']['changed_categories']:
            raise ValueError('Current-finance change categories differ from preflight')

    durable_json(attempt_path, dict(
        status='PUBLISH_STARTED_DO_NOT_BLINDLY_RERUN', production_writes=True,
        plan_sha256=receipt['plan_sha256'], completed=[]))
    completed = []
    query_ids = []
    recovered_queries = []
    def send(operation, table, columns, rows, query_id):
        started_at = int(time.time())
        try:
            operation()
        except Exception:
            if plan.get('schema_version') != 6:
                raise
            from reference_send_recovery import confirm
            try:
                confirmed = confirm(db, table, list(columns), list(rows), query_id, started_at)
            except Exception:
                confirmed = False
            if not confirmed:
                raise
            recovered_queries.append(query_id)
    for market in MARKETS if scope != 'finance' else ():
        _, missing, changed = weight_data[market]
        if missing:
            query_id = 'hikyuu-daily-weight-insert-' + market.lower() + '-' + uuid.uuid4().hex
            durable_json(attempt_path, dict(
                status='WRITE_PENDING_OR_ATTEMPTED', production_writes=True,
                action='weight-insert-' + market, query_id=query_id,
                completed=completed))
            send(lambda: insert_json(db, 'stkweight', WEIGHT_FIELDS, missing, query_id),
                 'stkweight', WEIGHT_FIELDS, missing, query_id)
            query_ids.append(query_id)
            completed.append('weight-insert-' + market)
        for index, row in enumerate(changed):
            query_id = ('hikyuu-daily-weight-update-' + market.lower() + '-'
                        + str(index) + '-' + uuid.uuid4().hex)
            durable_json(attempt_path, dict(
                status='WRITE_PENDING_OR_ATTEMPTED', production_writes=True,
                action='weight-update-' + market + '-' + str(index),
                query_id=query_id, completed=completed))
            send(lambda: db.request(weight_update_sql(row), write=True, query_id=query_id),
                 'stkweight', WEIGHT_FIELDS, [row], query_id)
            query_ids.append(query_id)
            completed.append('weight-update-' + market + '-' + str(index))

    if finance_missing:
        query_id = 'hikyuu-daily-finance-insert-' + uuid.uuid4().hex
        durable_json(attempt_path, dict(
            status='WRITE_PENDING_OR_ATTEMPTED', production_writes=True,
            action='finance-insert', query_id=query_id, completed=completed))
        send(lambda: insert_json(db, 'stkfinance', finance_columns, finance_missing, query_id),
             'stkfinance', finance_columns, finance_missing, query_id)
        query_ids.append(query_id)
        completed.append('finance-insert')
    for index, row in enumerate(finance_changed):
        query_id = 'hikyuu-daily-finance-update-' + str(index) + '-' + uuid.uuid4().hex
        durable_json(attempt_path, dict(
            status='WRITE_PENDING_OR_ATTEMPTED', production_writes=True,
            action='finance-update-' + str(index), query_id=query_id,
            completed=completed))
        send(lambda: db.request(finance_update_sql(row, finance_columns),
                                write=True, query_id=query_id),
             'stkfinance', finance_columns, [row], query_id)
        query_ids.append(query_id)
        completed.append('finance-update-' + str(index))

    for market in MARKETS if scope != 'finance' else ():
        source_map = weight_data[market][0]
        result = compare_weights(source_map, weight_target_rows(db, market))
        if any(result[name] for name in (
                'missing_target_rows', 'extra_target_rows', 'changed_value_rows')):
            raise ValueError('Weight target differs after publish: ' + market)
    finance_after = db.rows(TARGET_SQL) if scope != 'weight' else []
    if scope != 'weight' and finance_after != finance_desired:
        raise ValueError('Current-finance target differs after publish')
    if table_metadata(db) != metadata:
        raise ValueError('Reference table metadata changed during publish')
    durable_json(attempt_path, dict(
        status='PUBLISHED_AND_EXACTLY_VERIFIED', production_writes=True,
        completed=completed, query_ids=query_ids, recovered_queries=recovered_queries))
    result = dict(
        status='HIKYUU_DAILY_REFERENCE_UPDATES_PUBLISHED_AND_EXACTLY_VERIFIED',
        production_writes=bool(completed),
        weight_rows_by_market={market: len(value[0]) for market, value in weight_data.items()},
        weight_inserted_rows=sum(len(value[1]) for value in weight_data.values()),
        weight_updated_rows=sum(len(value[2]) for value in weight_data.values()),
        weight_held_source_failures=sum(len(value.get('unavailable', []))
                                        for value in plan['weights'].values()),
        weight_held_symbols=[symbol for v in plan['weights'].values()
                             for symbol in v.get('classification', {}).get('held_symbols', [])],
        weight_price_held_symbols=[s for v in plan['weights'].values()
                             for s in v.get('classification', {}).get('price_held_symbols', [])],
        weight_capital_held_symbols=[s for v in plan['weights'].values()
                             for s in v.get('classification', {}).get('capital_held_symbols', [])],
        finance_rows=len(finance_after), finance_inserted_rows=len(finance_missing),
        finance_updated_rows=len(finance_changed),
        finance_held_invalid_rows=plan['finance']['held_invalid'] if plan['finance'] else 0,
        finance_held_source_failures=plan['finance'].get('held_source_failures', 0) if plan['finance'] else 0,
        completed_writes=len(completed), recovered_queries=recovered_queries,
        plan_sha256=receipt['plan_sha256'],
        report_directory=str(plan_directory))
    durable_json(plan_directory / 'publish.json', result)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('phase', choices=('preflight', 'publish'))
    parser.add_argument('--plan-directory', type=Path)
    args = parser.parse_args()
    if os.name != 'posix' or os.environ.get('SUDO_USER') != 'chenhao':
        raise ValueError('Run through sudo from the chenhao login')
    if (args.phase == 'publish') != (args.plan_directory is not None):
        raise ValueError('Publish requires exactly one --plan-directory')
    with writer_lock():
        auth = json.loads(subprocess.check_output(
            ['sudo', '-n', 'python3', '-c', READER], text=True))
        db = MinuteDB(auth)
        try:
            report = (preflight(db) if args.phase == 'preflight'
                      else publish(db, args.plan_directory))
            print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)
            return 0
        except Exception as exc:
            print(json.dumps(dict(
                status='HIKYUU_DAILY_REFERENCE_UPDATE_STOPPED_REQUIRES_REVIEW',
                production_writes=False if args.phase == 'preflight' else None,
                do_not_rerun=args.phase == 'publish', phase=args.phase,
                error=str(exc)), ensure_ascii=False, indent=2), flush=True)
            return 1


if __name__ == '__main__':
    raise SystemExit(main())
