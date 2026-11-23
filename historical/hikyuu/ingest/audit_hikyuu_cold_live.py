"""Read-only live-table, native K-line and finance smoke checks after cold migration."""
import argparse
from collections import Counter
from datetime import datetime, timedelta
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / 'historical/hikyuu/migration'))
from hikyuu_daily_incremental import CLIENT_WORKER, auth_and_db, durable_json
from probe_native_finance_read import MARKER, SYMBOLS as FINANCE_SYMBOLS, WORKER as FINANCE_WORKER, sql_samples
from test_qmt_isolated import PYTHON, compare_client
from historical.hikyuu.ingest.copy_hikyuu_tables_to_cold import BASE, TARGETS, table_info, table_parts
from historical.hikyuu.ingest.switch_cold_day_k import service_status
from historical.hikyuu.ingest.switch_finance_with_reviewed_views import FinanceViewReview
from historical.hikyuu.ingest.switch_hikyuu_cold_tables import RUN, SWITCH, pair_matches
from historical.hikyuu.ingest.verify_cold_day_client import SYMBOLS

PERIODS = {'day_k': 'DAY', 'min_k': '1MIN', 'min5_k': '5MIN', 'min15_k': '15MIN',
           'min30_k': '30MIN', 'min60_k': '60MIN', 'week_k': 'WEEK',
           'month_k': 'MONTH', 'quarter_k': 'QUARTER', 'year_k': 'YEAR'}
LONG = {'week_k', 'month_k', 'quarter_k', 'year_k'}
KLINE_SYMBOLS = SYMBOLS + [('BJ', '899050'), ('SH', '000001'), ('SZ', '399001')]


def check_pair(source_id, copy_id, live, backup, live_parts, backup_parts):
    if (str(live['uuid']), str(backup['uuid'])) != (str(copy_id), str(source_id)):
        raise ValueError('Unexpected live/backup table identity')
    if (not live['data_paths'] or any(not p.startswith('/cold/clickhouse/store/') for p in live['data_paths'])
            or not backup['data_paths'] or any(not p.startswith('/var/lib/clickhouse/') for p in backup['data_paths'])):
        raise ValueError('Unexpected live/backup path')
    if any(p['disk_name'] != 'cold_hdd' for p in live_parts) or any(p['disk_name'] != 'default' for p in backup_parts):
        raise ValueError('Unexpected live/backup parts disk')


def inventory(db):
    results = []
    for database, name in TARGETS:
        copy = name + '_cold_copy_20261102'
        if (database, name) == ('hku_data', 'day_k'):
            copy_state = json.loads((BASE / 'day_k_cold_copy_20261102/state.json').read_text(encoding='utf-8'))
            swap_state = json.loads((BASE / 'day_k_cold_switch_20261102/state.json').read_text(encoding='utf-8'))
            if (copy_state.get('status') != 'COLD_DAY_COPY_FINGERPRINT_VERIFIED' or
                    swap_state.get('status') != 'COLD_DAY_SWITCH_CLIENT_VERIFIED'):
                raise ValueError('Day switch receipt missing')
            old, new = copy_state['source']['uuid'], copy_state['copy_uuid']
        else:
            copy_state = json.loads((RUN / (database + '.' + name) / 'state.json').read_text(encoding='utf-8'))
            swap_state = json.loads((SWITCH / (database + '.' + name) / 'state.json').read_text(encoding='utf-8'))
            if (copy_state.get('status') != 'COLD_COPY_FINGERPRINT_VERIFIED' or
                    swap_state.get('status') != 'COLD_TABLE_SWITCH_VERIFIED'):
                raise ValueError('Switch receipt missing: ' + database + '.' + name)
            old, new = copy_state['source']['uuid'], copy_state['target_uuid']
        if swap_state.get('original_deleted') is not False:
            raise ValueError('Backup deletion status changed')
        live, backup = table_info(db, database, name), table_info(db, database, copy)
        live_parts, backup_parts = table_parts(db, database, name), table_parts(db, database, copy)
        check_pair(old, new, live, backup, live_parts, backup_parts)
        results.append(dict(table=database + '.' + name, live_uuid=live['uuid'], backup_uuid=backup['uuid'],
                            live_rows=sum(int(x['rows']) for x in live_parts),
                            backup_rows=sum(int(x['rows']) for x in backup_parts),
                            live_bytes=sum(int(x['bytes']) for x in live_parts),
                            backup_bytes=sum(int(x['bytes']) for x in backup_parts)))
    return results


def client_cases(db):
    cases, expected = [], {}
    for table in PERIODS:
        expected[table] = []
        for market, code in KLINE_SYMBOLS:
            rows = db.rows("SELECT toString(market) AS market,toString(code) AS code,"
                           "toUnixTimestamp(date) AS date,open,high,low,close,amount,volume "
                           "FROM hku_data." + table + " WHERE market='" + market + "' AND code='" + code +
                           "' ORDER BY date DESC LIMIT 1")
            if not rows:
                continue
            row = rows[0]
            for field in ('date', 'open', 'high', 'low', 'close', 'amount', 'volume'):
                row[field] = int(row[field])
            expected[table].append(row)
            moment = datetime.fromtimestamp(row['date'], ZoneInfo('Asia/Shanghai'))
            end = moment + (timedelta(days=1) if table in LONG else timedelta(minutes=1))
            cases.append(dict(table=table, market=market, code=code,
                              start=int(moment.strftime('%Y%m%d%H%M')),
                              end=int(end.strftime('%Y%m%d%H%M'))))
        if not expected[table]:
            raise ValueError('No native-client sample for ' + table)
    return cases, expected


def client_run(auth, worker, payload, output, label):
    result = subprocess.run(['sudo', '-n', '-H', '-u', 'xuanling', str(PYTHON), '-u', '-c', worker],
                            input=json.dumps(payload), text=True, capture_output=True, timeout=600)
    log = result.stdout + '\n' + result.stderr
    if auth['pwd']:
        log = log.replace(auth['pwd'], '[REDACTED]')
    (output / (label + '.log')).write_text(log, encoding='utf-8')
    if result.returncode:
        raise ValueError('Native ' + label + ' client failed; see ' + str(output / (label + '.log')))
    return result.stdout


def main():
    if os.name != 'posix' or os.geteuid() != 0:
        raise ValueError('Run as root on Linux')
    import pwd
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--view-report', required=True, type=Path)
    args = parser.parse_args()
    view_report = args.view_report.resolve(strict=True)
    if BASE.resolve() not in view_report.parents:
        raise ValueError('Unexpected view report location')
    captured = json.loads(view_report.read_text(encoding='utf-8'))
    finance_switch = json.loads((SWITCH / 'hku_base.historyfinance/state.json').read_text(encoding='utf-8'))
    if (finance_switch.get('status') != 'COLD_TABLE_SWITCH_VERIFIED' or
            not finance_switch.get('reviewed_views_after')):
        raise ValueError('Verified finance view-switch receipt missing')
    auth, db = auth_and_db()
    services = service_status()
    tables = inventory(db)
    review = FinanceViewReview(captured)
    view_results = review.snapshot(db)
    views_match_switch_sample = view_results == finance_switch['reviewed_views_after']
    cases, expected = client_cases(db)
    out = Path(tempfile.mkdtemp(prefix='final_live_audit_', dir=BASE))
    owner = pwd.getpwnam('xuanling')
    client_out = out / 'client'
    client_out.mkdir(mode=0o700)
    os.chmod(out, 0o755)
    os.chown(client_out, owner.pw_uid, owner.pw_gid)
    payload = dict(host=db.host, port=9000, user=auth['usr'], password=auth['pwd'], out=str(client_out), cases=cases)
    client_run(auth, CLIENT_WORKER, payload, out, 'kline')
    native = json.loads((client_out / 'client-rows.json').read_text(encoding='utf-8'))
    compare_client(expected, native)
    _, expected_again = client_cases(db)
    if expected_again != expected:
        raise ValueError('K-line sample changed during native read')
    finance_sql = sql_samples(db)
    finance_payload = dict(host=db.host, user=auth['usr'], password=auth['pwd'], out=str(client_out),
                           symbols=FINANCE_SYMBOLS)
    stdout = client_run(auth, FINANCE_WORKER, finance_payload, out, 'finance')
    lines = [line[len(MARKER):] for line in stdout.splitlines() if line.startswith(MARKER)]
    if len(lines) != 1:
        raise ValueError('Finance client result is unavailable')
    finance_native = json.loads(lines[0])
    if [(r['market'], r['code']) for r in finance_native] != [(r['market'], r['code']) for r in finance_sql]:
        raise ValueError('Finance client sample identities differ')
    if not any(r['finance_rows'] and r['history_rows'] and r['weight_rows'] for r in finance_sql):
        raise ValueError('No finance sample covers current, historical and weight data')
    for source, client in zip(finance_sql, finance_native):
        if ((source['finance_rows'] and not client['finance']) or
                (source['history_rows'] and not client['history_rows']) or
                (source['weight_rows'] and not client['weight_rows'])):
            raise ValueError('Finance or weight client sample is unexpectedly empty')
    after = inventory(db)
    changed_live = []
    for before, current in zip(tables, after):
        if any(before[key] != current[key] for key in ('table', 'live_uuid', 'backup_uuid', 'backup_rows')):
            raise ValueError('Live/backup identity or backup row count changed during audit')
        if before['live_rows'] != current['live_rows']:
            changed_live.append(before['table'])
    service_status()
    count_differences = [dict(table=r['table'], live_rows=r['live_rows'], backup_rows=r['backup_rows'])
                         for r in after if r['live_rows'] != r['backup_rows']]
    empty_optional_periods = [r['table'] for r in after if r['table'] in
                              ('hku_data.halfyear_k', 'hku_data.hour2_k') and not r['live_rows']]
    disk_free_gib = {path: round(shutil.disk_usage(path).free / 1024**3, 2) for path in ('/data', '/cold')}
    report = dict(status='HIKYUU_COLD_LIVE_SAMPLE_AUDIT_PASSED', production_writes=False,
                  tables=tables, kline_client_counts=dict(Counter(r['table'] for r in native)),
                  kline_symbols=sorted({r['market'] + '.' + r['code'] for r in native}),
                  finance_samples=[dict(market=r['market'], code=r['code'],
                                        history_rows=r['history_rows'], weight_rows=r['weight_rows'])
                                   for r in finance_native], views_match_switch_sample=views_match_switch_sample,
                  live_backup_count_differences=count_differences,
                  empty_optional_periods=empty_optional_periods,
                  disk_free_gib=disk_free_gib,
                  services_active=services, live_row_count_changed_during_audit=changed_live, original_deleted=False,
                  limitations=['Native finance checks presence, not complete equality',
                               'Application service endpoints not individually tested',
                               'Backups need fresh integrity and dependency review before deletion'])
    durable_json(out / 'report.json', report)
    print(json.dumps(dict(status=report['status'], tables=len(tables),
                          kline_client_counts=report['kline_client_counts'],
                          kline_symbols=report['kline_symbols'],
                          finance_samples=report['finance_samples'],
                          views_match_switch_sample=views_match_switch_sample,
                          live_row_count_changed_during_audit=changed_live,
                          live_backup_count_differences=count_differences,
                          empty_optional_periods=empty_optional_periods,
                          disk_free_gib=disk_free_gib,
                          original_deleted=False, report=str(out / 'report.json')), ensure_ascii=False), flush=True)


if __name__ == '__main__':
    main()
