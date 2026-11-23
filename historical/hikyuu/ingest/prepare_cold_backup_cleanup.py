"""Read-only full verification and manifest for pre-migration backup tables."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / 'historical/hikyuu/migration'))
from hikyuu_daily_incremental import auth_and_db, durable_json
from historical.hikyuu.ingest.copy_day_k_to_cold import fingerprint as day_fingerprint
from historical.hikyuu.ingest.copy_hikyuu_tables_to_cold import BASE, TARGETS, CopyDB, fingerprint, table_columns, table_info
from historical.hikyuu.ingest.switch_cold_day_k import service_status
from historical.hikyuu.ingest.switch_hikyuu_cold_tables import RUN, SWITCH, active_parts, dependent_views, quiet_table
from historical.hikyuu.ingest.audit_hikyuu_cold_live import check_pair


def validate_audit(report):
    if (report.get('status') != 'HIKYUU_COLD_LIVE_SAMPLE_AUDIT_PASSED'
            or report.get('production_writes') is not False or report.get('original_deleted') is not False
            or report.get('views_match_switch_sample') is not True
            or report.get('live_backup_count_differences') or report.get('live_row_count_changed_during_audit')):
        raise ValueError('Live-client audit is missing, inconsistent or needs review')
    keys = [(r['table']) for r in report.get('tables', [])]
    if len(keys) != len(TARGETS) or set(keys) != {a + '.' + b for a, b in TARGETS}:
        raise ValueError('Live-client audit table inventory differs')


def validate_backup(expected, actual, before_parts, after_parts):
    if expected != actual:
        raise ValueError('Original backup content differs from the verified switch snapshot')
    if before_parts != after_parts:
        raise ValueError('Original backup parts changed during fingerprint')


def main():
    if os.name != 'posix' or os.geteuid() != 0:
        raise ValueError('Run as root on Linux')
    import fcntl
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--live-audit', required=True, type=Path)
    args = parser.parse_args()
    audit_path = args.live_audit.resolve(strict=True)
    if BASE.resolve() not in audit_path.parents:
        raise ValueError('Unexpected live audit path')
    raw = audit_path.read_bytes()
    audit = json.loads(raw)
    validate_audit(audit)
    auth, small_db = auth_and_db()
    db = CopyDB(auth)
    service_status()
    out = Path(tempfile.mkdtemp(prefix='backup_cleanup_plan_', dir=BASE))
    result = dict(status='BACKUP_CLEANUP_PLAN_STARTED_NO_DELETIONS', production_writes=False,
                  original_deleted=False, live_audit=str(audit_path),
                  live_audit_sha256=hashlib.sha256(raw).hexdigest(), tables=[])
    durable_json(out / 'report.json', result)
    try:
        with (BASE / 'day_k_cold_copy.lock').open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            for index, (database, name) in enumerate(TARGETS, 1):
                backup = name + '_cold_copy_20261102'
                if (database, name) == ('hku_data', 'day_k'):
                    copy_state = json.loads((BASE / 'day_k_cold_copy_20261102/state.json').read_text(encoding='utf-8'))
                    swap_state = json.loads((BASE / 'day_k_cold_switch_20261102/state.json').read_text(encoding='utf-8'))
                    if (copy_state.get('status') != 'COLD_DAY_COPY_FINGERPRINT_VERIFIED' or
                            swap_state.get('status') != 'COLD_DAY_SWITCH_CLIENT_VERIFIED'):
                        raise ValueError('Day copy or switch receipt missing')
                    old, new, expected = copy_state['source']['uuid'], copy_state['copy_uuid'], copy_state['source_after']
                else:
                    copy_state = json.loads((RUN / (database + '.' + name) / 'state.json').read_text(encoding='utf-8'))
                    swap_state = json.loads((SWITCH / (database + '.' + name) / 'state.json').read_text(encoding='utf-8'))
                    if (copy_state.get('status') != 'COLD_COPY_FINGERPRINT_VERIFIED' or
                            swap_state.get('status') != 'COLD_TABLE_SWITCH_VERIFIED'):
                        raise ValueError('Copy or switch receipt missing: ' + database + '.' + name)
                    old, new, expected = copy_state['source']['uuid'], copy_state['target_uuid'], copy_state['source_after']
                if swap_state.get('original_deleted') is not False:
                    raise ValueError('Unexpected backup deletion status')
                live, original = table_info(db, database, name), table_info(db, database, backup)
                live_parts, backup_parts = active_parts(db, database, name), active_parts(db, database, backup)
                live_disk = db.rows("SELECT disk_name FROM system.parts WHERE active=1 AND database='" + database +
                                    "' AND `table`='" + name + "' GROUP BY disk_name")
                backup_disk = db.rows("SELECT disk_name FROM system.parts WHERE active=1 AND database='" + database +
                                      "' AND `table`='" + backup + "' GROUP BY disk_name")
                check_pair(old, new, live, original, live_disk, backup_disk)
                views = dependent_views(db, database, backup)
                if views:
                    raise ValueError('A view refers to backup table: ' + database + '.' + backup)
                quiet_table(db, database, name, backup)
                if index in (2, 3) or index % 5 == 0:
                    print(json.dumps(dict(event='BACKUP_FINGERPRINT_PROGRESS', table=database + '.' + name,
                                          index=index, total=len(TARGETS))), flush=True)
                actual = (day_fingerprint(small_db, backup) if (database, name) == ('hku_data', 'day_k')
                          else fingerprint(db, database, backup, table_columns(db, database, backup)))
                validate_backup(expected, actual, backup_parts, active_parts(db, database, backup))
                if str(table_info(db, database, backup)['uuid']) != str(old):
                    raise ValueError('Backup identity changed during verification')
                result['tables'].append(dict(database=database, live=name, backup=backup,
                                             live_uuid=new, backup_uuid=old, backup_fingerprint=actual,
                                             backup_parts=backup_parts, live_parts_at_plan=live_parts,
                                             backup_active_bytes=sum(int(p['bytes_on_disk']) for p in backup_parts)))
                durable_json(out / 'report.json', result)
            service_status()
        result.update(status='BACKUP_CLEANUP_PLAN_VERIFIED_NO_DELETIONS',
                      backup_active_bytes=sum(item['backup_active_bytes'] for item in result['tables']),
                      limitations=['No backup table was deleted', 'External application endpoints were not individually tested',
                                   'Actual reclaimed space and ClickHouse drop timing can differ',
                                   'Deletion needs a fresh locked identity, dependency and backup-content check'])
        durable_json(out / 'report.json', result)
    except Exception as exc:
        result.update(status='BACKUP_CLEANUP_PLAN_STOPPED_NO_DELETIONS', error_type=type(exc).__name__, error=str(exc))
        durable_json(out / 'report.json', result)
        print(json.dumps(dict(status=result['status'], checked_tables=len(result['tables']),
                              error=str(exc), original_deleted=False, report=str(out / 'report.json')),
                         ensure_ascii=False), flush=True)
        raise SystemExit(1) from None
    print(json.dumps(dict(status=result['status'], tables=len(result['tables']),
                          backup_active_gib=round(result['backup_active_bytes'] / 1024**3, 2),
                          original_deleted=False, report=str(out / 'report.json')), ensure_ascii=False), flush=True)


if __name__ == '__main__':
    main()
