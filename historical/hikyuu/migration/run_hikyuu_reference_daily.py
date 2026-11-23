"""Reference-only daily entry point. No K-line collection or publishing stages."""
import argparse
import contextlib
import hashlib
import json
import os
import re
import tempfile
from pathlib import Path

from hikyuu_daily_incremental import CONTROL, HOST, PORT, auth_and_db, connect_tdx, durable_json
from hikyuu_daily_recovery import assert_no_unresolved_writes
from reviewed_weight_rules import assert_repair_clear
from run_hikyuu_daily_incremental import daily_run_lock
from hikyuu_daily_stock_discovery import sync as sync_directory
from reference_stage_retry import run_directory_stage, run_reference_stage
from reference_scoped_updates import run_scope, merge as merge_scopes
from reference_directory_recovery import recover_pending
from sync_hikyuu_daily_reference_updates import preflight, publish, writer_lock
from import_current_finance import TARGET_SQL
import weight_review_ledger as review_ledger
from reference_notifications import notify_failure, notify_pending, mark_failure_recovered
from reference_recovery_notifications import notify_recovery


class ReferenceDB:
    """Deny accidental market-table writes at the database call boundary."""
    def __init__(self, db):
        self.db = db
        self.write_attempted = False

    def rows(self, sql, **kwargs):
        return self.db.rows(sql, **kwargs)

    def request(self, sql, *, write=False, **kwargs):
        if write:
            header = sql.split('FORMAT JSONEachRow', 1)[0]
            if (not re.match(r'^(?:INSERT INTO|ALTER TABLE) hku_base\.(?:stock|stkweight|stkfinance)\b', header)
                    or ';' in header or '--' in header or '/*' in header
                    or re.search(r'\bhku_data\b', header, re.I)
                    or (header.startswith('ALTER TABLE') and ' UPDATE ' not in header)):
                raise ValueError('Reference-only write boundary rejected SQL')
            self.write_attempted = True
        return self.db.request(sql, write=write, **kwargs)


def run(db, execute=False, *, directory_coverage_connector=None, scoped_reference=False):
    assert_repair_clear(CONTROL)
    assert_no_unresolved_writes(CONTROL)
    if not scoped_reference:
        review_ledger.load()
    guarded = ReferenceDB(db)
    # Only a proven no-write transient directory error can be isolated.  A
    # possibly submitted insert must still stop behind the existing journal.
    def record_directory(value):
        if execute:
            durable_json(CONTROL / 'stock-discovery' / 'retry-state.json', value)

    options = {} if directory_coverage_connector is None else {'coverage_connector': directory_coverage_connector}
    directory = run_directory_stage(
        lambda: sync_directory(guarded, execute=execute, **options),
        lambda: assert_no_unresolved_writes(CONTROL), record_directory)
    def record_reference(value):
        if execute:
            durable_json(CONTROL / 'reference-updates' / 'retry-state.json', value)

    with writer_lock():
        if scoped_reference:
            results = {}
            for scope in ('weight', 'finance'):
                def record_scoped(value, name=scope):
                    if execute:
                        durable_json(CONTROL / 'reference-updates' / ('retry-state-' + name + '.json'),
                                     dict(value, reference_scope=name))
                results[scope] = run_scope(
                    scope, prepare=lambda name: preflight(guarded, isolate=True, scope=name),
                    publish=lambda path: publish(guarded, path), execute=execute,
                    assert_clear=lambda: assert_no_unresolved_writes(CONTROL), record=record_scoped)
            result = merge_scopes(results)
        else:
            result = run_reference_stage(
                lambda: preflight(guarded, isolate=True),
                lambda path: publish(guarded, path), execute,
                lambda: assert_no_unresolved_writes(CONTROL), record_reference)
    status = ('REFERENCE_ONLY_UPDATES_RETRY_PENDING' if result.get('retry_exhausted')
              else 'REFERENCE_ONLY_DIRECTORY_RETRY_PENDING' if directory.get('retry_exhausted')
              else 'REFERENCE_ONLY_DIRECTORY_REVIEW_REQUIRED'
                   if directory.get('status') == 'STOCK_DIRECTORY_REVIEW_PENDING'
              else 'REFERENCE_ONLY_VERIFIED_WITH_HELD_WEIGHTS' if result.get('weight_held_symbols')
              else 'REFERENCE_ONLY_VERIFIED') if execute else 'REFERENCE_ONLY_PREFLIGHT_NO_WRITES'
    return dict(status=status,
                production_writes=guarded.write_attempted, kline_write_stages=0,
                stock_directory=directory, reference_updates=result)


def market_snapshot(db):
    tables = db.rows("SELECT name,uuid,engine,create_table_query FROM system.tables "
                     "WHERE database='hku_data' ORDER BY name")
    if not tables:
        raise ValueError('Market database inventory is empty')
    if db.rows("SELECT `table`,mutation_id FROM system.mutations "
               "WHERE database='hku_data' AND NOT is_done"):
        raise ValueError('Market mutation is pending; postpone reference trial')
    parts = db.rows("SELECT `table`,count() AS parts,sum(rows) AS rows,"
                    "sum(cityHash64(tuple(name,hash_of_all_files))) AS checksum "
                    "FROM system.parts WHERE database='hku_data' AND active "
                    "GROUP BY `table` ORDER BY `table`")
    return dict(tables=tables, active_parts=parts)


def recover_directory(db, *, coverage_connector=None):
    """Retry only a durable, proven no-write directory failure.

    The entry point holds daily_run_lock. The directory publisher also holds
    its existing writer lock and journal; uncertain writes remain blocked.
    """
    assert_repair_clear(CONTROL)
    guarded = ReferenceDB(db)
    result = recover_pending(
        CONTROL / 'stock-discovery' / 'retry-state.json',
        sync_directory=lambda **kwargs: sync_directory(guarded, **kwargs),
        assert_clear=lambda: assert_no_unresolved_writes(CONTROL),
        save=durable_json, coverage_connector=coverage_connector)
    return dict(result, kline_write_stages=0)


def recover_reference_updates(db):
    """Retry a recorded read-only reference audit failure; never replay a send."""
    path = CONTROL / 'reference-updates' / 'retry-state.json'
    if not path.exists():
        return dict(status='REFERENCE_RETRY_NOT_REQUIRED', production_writes=False,
                    kline_write_stages=0)
    if path.is_symlink() or not path.is_file() or path.stat().st_size > 1048576:
        raise ValueError('Invalid reference retry state')
    pending = json.loads(path.read_text(encoding='utf-8'))
    if pending.get('status') == 'HIKYUU_DAILY_REFERENCE_UPDATES_PUBLISHED_AND_EXACTLY_VERIFIED':
        return dict(status='REFERENCE_RETRY_NOT_REQUIRED', production_writes=False,
                    kline_write_stages=0, completed_recovery=pending if pending.get('recovery_id') else None)
    if (pending.get('status') != 'REFERENCE_UPDATES_RETRY_PENDING'
            or pending.get('production_writes') is not False):
        raise ValueError('Reference retry state requires reconciliation')
    assert_repair_clear(CONTROL)
    origin = pending.get('report_directory') or pending.get('previous_publish_directory')
    if not isinstance(origin, str) or not origin:
        raise ValueError('Reference retry lacks its original evidence identity')
    recovery_id = hashlib.sha256(origin.encode('utf-8')).hexdigest()
    guarded = ReferenceDB(db)
    def record(value):
        if value.get('status') == 'HIKYUU_DAILY_REFERENCE_UPDATES_PUBLISHED_AND_EXACTLY_VERIFIED':
            value = dict(value, recovery_id=recovery_id)
        durable_json(path, value)
    with writer_lock():
        result = run_reference_stage(
            lambda: preflight(guarded, isolate=True),
            lambda plan: publish(guarded, plan), True,
            lambda: assert_no_unresolved_writes(CONTROL),
            record)
    if result.get('retry_exhausted'):
        return dict(result, status='REFERENCE_ONLY_UPDATES_RETRY_PENDING',
                    kline_write_stages=0)
    return dict(result, recovery_id=recovery_id, kline_write_stages=0)


def recover_scoped_reference_updates(db, scope):
    """Re-read only a pending source scope; never repeat an uncertain send."""
    if scope not in ('weight', 'finance'):
        raise ValueError('Invalid reference retry scope')
    path = CONTROL / 'reference-updates' / ('retry-state-' + scope + '.json')
    if not path.exists():
        return dict(status='REFERENCE_RETRY_NOT_REQUIRED', production_writes=False,
                    reference_scope=scope, kline_write_stages=0)
    if path.is_symlink() or not path.is_file() or path.stat().st_size > 1048576:
        raise ValueError('Invalid reference retry state')
    pending = json.loads(path.read_text(encoding='utf-8'))
    if pending.get('reference_scope') != scope:
        raise ValueError('Reference retry scope differs')
    if pending.get('status') == 'HIKYUU_DAILY_REFERENCE_UPDATES_PUBLISHED_AND_EXACTLY_VERIFIED':
        return dict(status='REFERENCE_RETRY_NOT_REQUIRED', production_writes=False,
                    reference_scope=scope, kline_write_stages=0,
                    completed_recovery=pending if pending.get('recovery_id') else None)
    if (pending.get('status') not in ('REFERENCE_UPDATES_RETRY_PENDING', 'REFERENCE_SCOPE_REVIEW_PENDING')
            or pending.get('production_writes') is not False):
        raise ValueError('Reference retry state requires reconciliation')
    assert_repair_clear(CONTROL)
    origin = pending.get('report_directory') or pending.get('previous_publish_directory') or str(path)
    if not isinstance(origin, str) or not origin:
        raise ValueError('Reference retry lacks its evidence identity')
    recovery_id = hashlib.sha256((scope + ':' + origin).encode('utf-8')).hexdigest()
    guarded = ReferenceDB(db)
    def record(value):
        value = dict(value, reference_scope=scope)
        if value.get('status') == 'HIKYUU_DAILY_REFERENCE_UPDATES_PUBLISHED_AND_EXACTLY_VERIFIED':
            value['recovery_id'] = recovery_id
        durable_json(path, value)
    with writer_lock():
        result = run_scope(scope, prepare=lambda name: preflight(guarded, isolate=True, scope=name),
                           publish=lambda plan: publish(guarded, plan), execute=True,
                           assert_clear=lambda: assert_no_unresolved_writes(CONTROL), record=record)
    if result.get('retry_exhausted'):
        return dict(result, status='REFERENCE_ONLY_UPDATES_RETRY_PENDING',
                    reference_scope=scope, kline_write_stages=0)
    return dict(result, recovery_id=recovery_id, reference_scope=scope, kline_write_stages=0)


def trial(db, plan_directory, output):
    assert_repair_clear(CONTROL)
    with writer_lock():
        # The pinned publisher checks plan hashes, rule version, target state and
        # prior attempts before writing. No stock discovery or source recapture.
        before = market_snapshot(db)
        durable_json(output / 'market-before.json', before)
        durable_json(output / 'finance-before.json', db.rows(TARGET_SQL))
        result = publish(db, plan_directory)
        durable_json(output / 'reference-published.json', result)
        after = market_snapshot(db)
        durable_json(output / 'market-after.json', after)
        if after != before:
            raise ValueError('Market part inventory changed; review background merges or other writers; do not rerun')
    return dict(status='REFERENCE_ONLY_TRIAL_VERIFIED', production_writes=result['production_writes'],
                kline_write_stages=0, market_parts_unchanged=True,
                pinned_plan=str(plan_directory), reference_updates=result)


def deliver_notifications(result, code, *, execute, environ=None):
    """Notify new review events once; keep write outcome distinct from delivery."""
    if not execute:
        return {}, code
    environ = os.environ if environ is None else environ
    if not environ.get('CREDENTIALS_DIRECTORY'):
        return dict(status='NOT_CONFIGURED'), code
    try:
        if code:
            return notify_failure(result, environ=environ), code
        failure_uncertain = mark_failure_recovered()
        notification = notify_pending(environ=environ)
        if failure_uncertain:
            notification['prior_failure_delivery_uncertain'] = True
        if (failure_uncertain or notification['status'] in ('NOT_CONFIGURED', 'UNCERTAIN_REQUIRES_REVIEW')
                or notification.get('uncertain', 0)):
            code = 2
        return notification, code
    except Exception as exc:
        return dict(status='NOTIFICATION_REQUIRES_REVIEW', error_type=type(exc).__name__), code or 2


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--execute', action='store_true')
    parser.add_argument('--plan-directory', type=Path)
    parser.add_argument('--directory-round2', action='store_true',
                        help='Use the verified round2 protocol only for new-stock native-bar checks')
    parser.add_argument('--directory-round2-sdk-root', type=Path,
                        help='Separate, read-only SDK package overlay')
    parser.add_argument('--scoped-reference-updates', action='store_true',
                        help='Run finance and weight as separate journaled stages')
    parser.add_argument('--recover-directory', action='store_true',
                        help='Retry a recorded no-write directory failure')
    parser.add_argument('--recover-reference', action='store_true',
                        help='Retry a recorded no-write reference audit failure')
    parser.add_argument('--recover-reference-scope', choices=('weight', 'finance'),
                        help='Retry one recorded no-write reference scope')
    args = parser.parse_args()
    if args.plan_directory and not args.execute:
        parser.error('--plan-directory requires --execute')
    if args.plan_directory and args.directory_round2:
        parser.error('--directory-round2 cannot be used with --plan-directory')
    if args.directory_round2_sdk_root and not args.directory_round2:
        parser.error('--directory-round2-sdk-root requires --directory-round2')
    if args.recover_directory and (not args.execute or args.plan_directory):
        parser.error('--recover-directory requires --execute and no --plan-directory')
    if args.recover_reference and (not args.execute or args.plan_directory
                                   or args.recover_directory or args.directory_round2 or args.recover_reference_scope):
        parser.error('--recover-reference requires --execute and no other recovery options')
    if args.recover_reference_scope and (not args.execute or args.plan_directory or args.recover_directory
                                         or args.directory_round2 or args.scoped_reference_updates):
        parser.error('--recover-reference-scope requires --execute and no other recovery options')
    connector = None
    if args.directory_round2:
        from reference_round2_adapter import connect_reference_round2
        connector = lambda: connect_reference_round2(connect_tdx, HOST, PORT,
                                                     sdk_root=args.directory_round2_sdk_root)
    root = CONTROL / 'reference-only-runs'
    root.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='run_', dir=root))
    db = None
    auth = None
    try:
        with daily_run_lock(), (output / 'detail.log').open('w') as log, contextlib.redirect_stdout(log), contextlib.redirect_stderr(log):
            auth, raw_db = auth_and_db()
            db = ReferenceDB(raw_db)
            result = (trial(db, args.plan_directory.resolve(), output) if args.plan_directory
                      else recover_directory(db, coverage_connector=connector) if args.recover_directory
                      else recover_reference_updates(db) if args.recover_reference
                      else recover_scoped_reference_updates(db, args.recover_reference_scope) if args.recover_reference_scope
                      else run(db, args.execute, directory_coverage_connector=connector,
                               scoped_reference=args.scoped_reference_updates))
        code = 2 if result.get('status') in ('REFERENCE_ONLY_DIRECTORY_RETRY_PENDING',
                                              'REFERENCE_ONLY_UPDATES_RETRY_PENDING',
                                              'REFERENCE_ONLY_DIRECTORY_REVIEW_REQUIRED',
                                              'REFERENCE_UPDATES_RETRY_PENDING',
                                              'DIRECTORY_RETRY_PENDING', 'DIRECTORY_REVIEW_PENDING') else 0
    except Exception as exc:
        # A write may have reached ClickHouse even when no response was received.
        result = dict(status='REFERENCE_ONLY_STOPPED_REQUIRES_REVIEW',
                      production_writes=None if db and db.write_attempted else False,
                      error_type=type(exc).__name__,
                      error=str(exc).replace(auth['pwd'], '[REDACTED]') if auth else str(exc),
                      kline_write_stages=0)
        code = 1
    result['report_directory'] = str(output)
    durable_json(output / 'report.json', result)
    # A retry's success must not mark an unrelated finance/weight failure as
    # recovered; the normal run owns those notification states.
    if args.recover_directory or args.recover_reference or args.recover_reference_scope:
        try:
            notification = notify_recovery('directory' if args.recover_directory else 'reference', result)
        except Exception as exc:
            notification = dict(status='NOTIFICATION_REQUIRES_REVIEW',
                                error_type=type(exc).__name__)
    else:
        notification, code = deliver_notifications(result, code, execute=args.execute)
    if notification:
        result['notification'] = notification
        durable_json(output / 'report.json', result)
    reference = result.get('reference_updates', {})
    print(json.dumps(dict(status=result['status'], production_writes=result['production_writes'],
                          kline_write_stages=0, held_symbols=reference.get('weight_held_symbols'),
                          price_held_symbols=reference.get('weight_price_held_symbols'),
                          capital_held_symbols=reference.get('weight_capital_held_symbols'),
                          selected_weight_rows=reference.get('weight_selected_rows'),
                          finance_update_candidates=reference.get('finance_changed_valid_rows'),
                          finance_held_source_failures=reference.get('finance_held_source_failures'),
                          weight_held_source_failures=reference.get('weight_held_source_failures'),
                          market_parts_unchanged=result.get('market_parts_unchanged'),
                          weight_inserted_rows=reference.get('weight_inserted_rows'),
                          weight_updated_rows=reference.get('weight_updated_rows'),
                          finance_inserted_rows=reference.get('finance_inserted_rows'),
                          finance_updated_rows=reference.get('finance_updated_rows'),
                          notification=result.get('notification'),
                          error=result.get('error'), report_directory=str(output)), ensure_ascii=False))
    return code


if __name__ == '__main__':
    raise SystemExit(main())
