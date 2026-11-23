"""Read-only comparison of accepted daily equity rows with official TDX bars."""
import hashlib
import json
import os
from pathlib import Path
import tempfile
import time

from audit_hikyuu_daily_release import accepted_daily_release
from hikyuu_daily_incremental import (
    CONTROL, MODULE_SHA256, PYTHON, auth_and_db, capture_equity_period,
    connect_tdx, durable_json, enabled_periods, equity_identities,
    equity_target_state, load_registry, tdx_dates_ready)


SOURCE_POLICY = 'HIKYUU_OFFICIAL_TDX_ALL_KLINES'


def audit(db, api, output, dates, periods, keys, workers=8):
    if not dates or dates != sorted(set(dates)):
        raise ValueError('Accepted daily dates are empty, unordered or duplicated')
    if not tdx_dates_ready(api, dates, periods):
        raise ValueError('Official TDX sessions are incomplete for accepted dates')
    by_period = {}
    for period in periods:
        captured = capture_equity_period(
            api, period, dates, keys, output, workers=workers)
        states = []
        for item in captured['files']:
            target = equity_target_state(db, period, item['day'], item)
            states.append(dict(day=item['day'], state=target['state'],
                               source_rows=item['rows'],
                               source_sha256=item['sha256'],
                               target_sha256=target['sha256']))
        counts = {state: sum(row['state'] == state for row in states)
                  for state in ('EXACT', 'EMPTY', 'CONFLICT')}
        by_period[period['name']] = dict(
            source_rows=sum(item['rows'] for item in captured['files']),
            source_rows_by_market={market: sum(
                int(item['rows_by_market'].get(market, 0))
                for item in captured['files'])
                for market in ('BJ', 'SH', 'SZ')},
            source_requests=captured['source_requests'],
            source_workers=captured['source_workers'],
            target_states=counts, comparisons=states)
    return by_period


def console(report):
    value = {name: report[name] for name in (
        'status', 'production_writes', 'source_policy', 'accepted_dates',
        'equity_identities', 'by_period', 'elapsed_seconds',
        'report_directory', 'error') if name in report}
    if 'by_period' in value:
        value['by_period'] = {
            name: {field: detail[field] for field in (
                'source_rows', 'source_rows_by_market', 'source_requests',
                'source_workers', 'target_states')}
            for name, detail in value['by_period'].items()}
    print(json.dumps(value, ensure_ascii=False, indent=2), flush=True)


def main():
    if os.name != 'posix' or os.environ.get('SUDO_USER') != 'chenhao':
        raise ValueError('Run with sudo from the chenhao login')
    root = CONTROL / 'tdx-equity-source-audits'
    root.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='run_', dir=root)).resolve()
    os.chmod(output, 0o755)
    started = time.monotonic()
    report = dict(status='STARTED_NO_WRITES', production_writes=False,
                  source_policy=SOURCE_POLICY, report_directory=str(output))
    durable_json(output / 'report.json', report)
    try:
        module = (Path(PYTHON).parent.parent
                  / 'lib/python3.12/site-packages/hikyuu/data/'
                  'pytdx_to_clickhouse.py')
        if hashlib.sha256(module.read_bytes()).hexdigest() != MODULE_SHA256:
            raise ValueError('Installed Hikyuu TDX importer changed')
        release = accepted_daily_release()
        dates = release['dates']
        if dates != ['2026-10-12', '2026-10-13', '2026-10-14',
                     '2026-10-15', '2026-10-16']:
            raise ValueError('Accepted legacy daily date scope changed')
        if any(item['plan'].get('schema_version') != 1
               for item in release['releases']):
            raise ValueError('Accepted legacy daily source plan changed')
        _, db = auth_and_db()
        periods = enabled_periods(load_registry())
        keys = equity_identities(db)
        api = connect_tdx()
        try:
            by_period = audit(db, api, output, dates, periods, keys)
        finally:
            api.disconnect()
        differences = sum(
            detail['target_states']['CONFLICT']
            + detail['target_states']['EMPTY'] for detail in by_period.values())
        report.update(
            status=('HIKYUU_DAILY_TDX_EQUITY_SOURCE_EXACT_NO_WRITES'
                    if differences == 0 else
                    'HIKYUU_DAILY_TDX_EQUITY_SOURCE_DIFFERENCES_NO_WRITES'),
            accepted_dates=dates, equity_identities=len(keys),
            by_period=by_period, differing_date_periods=differences,
            elapsed_seconds=round(time.monotonic() - started, 1))
    except Exception as exc:
        report.update(status='HIKYUU_DAILY_TDX_EQUITY_AUDIT_STOPPED_NO_WRITES',
                      error=str(exc)[:500],
                      elapsed_seconds=round(time.monotonic() - started, 1))
        raise
    finally:
        durable_json(output / 'report.json', report)
        console(report)


if __name__ == '__main__':
    main()
