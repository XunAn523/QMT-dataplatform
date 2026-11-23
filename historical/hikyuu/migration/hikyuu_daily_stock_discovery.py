"""Admit new equities only with official directory, IPO date and native bars.

Existing identities are never overwritten. Older missing listings require a
backfill, since adding them after the accepted watermark would hide a gap.
"""
import datetime as dt
import hashlib
import json
import re
import tempfile
from pathlib import Path
from zoneinfo import ZoneInfo

from audit_official_directory_sources import normalize_records
from hikyuu_daily_incremental import CONTROL, EQUITY_TYPES, MODULE_SHA256, connect_tdx, durable_json
from probe_index_kline_feasibility import MARKETS
from test_qmt_isolated import PYTHON

POLICY = 'OFFICIAL_DIRECTORY_TDX_IPO_AND_NATIVE_BARS_V1'


def registry_hash(value):
    return hashlib.sha256(json.dumps(value, ensure_ascii=False, sort_keys=True).encode()).hexdigest()


def official_directory():
    package = Path(PYTHON).parent.parent / 'lib/python3.12/site-packages/hikyuu/data'
    if hashlib.sha256((package / 'pytdx_to_clickhouse.py').read_bytes()).hexdigest() != MODULE_SHA256:
        raise ValueError('Official stock directory importer changed')
    from hikyuu.data.common import get_stk_code_name_list
    source = {}
    for market in ('BJ', 'SH', 'SZ'):
        records, held = normalize_records('stock', market, get_stk_code_name_list(market))
        if not records:
            raise ValueError('Official stock directory incomplete: ' + market)
        # normalize_records already isolates only code/name both-NaN placeholders,
        # the same accepted policy used by the normal directory audit.
        source.update(records)
    return source


def classify(market, code, rules):
    matches = [(len(row['codepre']), int(row['type'])) for row in rules
               if row['market'] == market and code.startswith(row['codepre'])]
    if not matches:
        raise ValueError('Missing stock prefix rule: ' + market + code)
    length = max(item[0] for item in matches)
    kinds = {kind for size, kind in matches if size == length}
    if len(kinds) != 1:
        raise ValueError('Ambiguous stock prefix rule: ' + market + code)
    return kinds.pop()


def finance_identity(api, market, code):
    value = api.get_finance_info(MARKETS[market], code)
    if (not isinstance(value, dict) or value.get('code') != code
            or value.get('market') != MARKETS[market]):
        raise ValueError('New stock TDX finance identity mismatch: ' + market + code)
    listed = value.get('ipo_date')
    if type(listed) is not int or not 19900101 <= listed <= 20991231:
        raise ValueError('New stock has no valid TDX IPO date: ' + market + code)
    dt.datetime.strptime(str(listed), '%Y%m%d')
    return listed


def validate_registry(value):
    if value.get('policy') != POLICY or value.get('schema_version') != 3:
        raise ValueError('Unknown automatic stock admission policy')
    lower, upper = value['watermark'], int(value['reviewed_at'].replace('-', ''))
    dt.date.fromisoformat(value['reviewed_at'])
    entries = value['entries']
    keys = [(row['market'], row['code']) for row in entries]
    if not 1 <= len(entries) <= 20 or keys != sorted(set(keys)):
        raise ValueError('Automatic stock admission scope is invalid')
    for row in entries:
        if (row['market'] not in MARKETS or not re.fullmatch(r'\d{6}', row['code'])
                or type(row['type']) is not int or row['type'] not in EQUITY_TYPES or row['valid'] != 1
                or row['endDate'] != 99999999
                or type(row['startDate']) is not int
                or not lower < row['startDate'] <= upper
                or not isinstance(row['name'], str) or not row['name'].strip()
                or row['official_names'] != [row['name']]):
            raise ValueError('New stock admission evidence is invalid')
        dt.datetime.strptime(str(row['startDate']), '%Y%m%d')


def discover(db, through=None):
    from prepare_hikyuu_daily_incremental import market_watermark
    _, watermark = market_watermark(db)
    today = dt.datetime.now(ZoneInfo('Asia/Shanghai')).date()
    cutoff = min(today, dt.date.fromisoformat(through)) if through else today
    source = official_directory()
    live = db.rows('SELECT market,code FROM hku_base.stock ORDER BY market,code')
    existing = {(row['market'], row['code']) for row in live}
    if len(existing) != len(live):
        raise ValueError('Stock directory has duplicate identities')
    rules = db.rows('SELECT market,codepre,type FROM hku_base.coderuletype')
    missing = []
    for (market, code), name in sorted(source.items()):
        if (market, code) in existing:
            continue
        kind = classify(market, code, rules)
        if kind == 3:  # B shares are outside the daily equity contract.
            continue
        if kind not in EQUITY_TYPES:
            raise ValueError('Official stock has unexpected type: ' + market + code)
        missing.append((market, code, name, kind))
    if len(missing) > 20:
        raise ValueError('Unexpected bulk stock directory additions; review required')
    entries, held = [], []
    if missing:
        api = connect_tdx()
        try:
            for market, code, name, kind in missing:
                listed = finance_identity(api, market, code)
                if listed > int(cutoff.strftime('%Y%m%d')):
                    held.append(dict(market=market, code=code, ipo_date=listed))
                    continue
                if listed <= watermark:
                    raise ValueError('Missing stock predates accepted watermark; backfill required: '
                                     + market + code)
                entries.append(dict(market=market, code=code, name=name, type=kind,
                                    valid=1, startDate=listed, endDate=99999999,
                                    official_names=[name]))
        finally:
            api.disconnect()
    value = dict(schema_version=3, policy=POLICY, watermark=watermark,
                 reviewed_at=cutoff.isoformat(), entries=entries)
    if entries:
        validate_registry(value)
    return value, held


def verify_source(registry, db):
    """Recheck identity evidence before the existing journaled publisher sends."""
    from prepare_hikyuu_daily_incremental import market_watermark
    if market_watermark(db)[1] != registry['watermark']:
        raise ValueError('Daily watermark changed before stock admission')
    source = official_directory()
    api = connect_tdx()
    try:
        for row in registry['entries']:
            if (source.get((row['market'], row['code'])) != row['name']
                    or finance_identity(api, row['market'], row['code']) != row['startDate']):
                raise ValueError('New stock source evidence changed before publication')
    finally:
        api.disconnect()


def sync(db, through=None, *, execute=True, coverage_connector=None):
    from sync_hikyuu_daily_stock_metadata import preflight, publish
    root = CONTROL / 'stock-discovery'
    root.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='run_', dir=root))
    report = dict(status='STOCK_DISCOVERY_STARTED', production_writes=False,
                  inserted_rows=0, report_directory=str(output))
    try:
        registry, held = discover(db, through)
        durable_json(output / 'discovery.json', dict(registry=registry, held=held))
        report.update(candidates=len(registry['entries']), held=len(held))
        if registry['entries']:
            options = {} if coverage_connector is None else {'coverage_connector': coverage_connector}
            plan = preflight(db=db, emit=False, automatic_registry=registry, **options)
            report['plan_directory'] = plan['report_directory']
            if execute:
                report.update(production_writes=None)
                result = publish(plan['report_directory'], db=db, emit=False, **options)
                report.update(production_writes=result['production_writes'],
                              inserted_rows=result['inserted_rows'],
                              publication_directory=result['report_directory'])
        report['status'] = 'STOCK_DISCOVERY_VERIFIED'
        return report
    except Exception as exc:
        from hikyuu_daily_recovery import DailyStageError
        # A marker is written durably before any INSERT. Only an attempted send
        # makes the outcome uncertain; source/preflight failures remain no-write.
        marker = (CONTROL / 'stock-metadata-attempts' / (registry_hash(registry) + '.json')
                  if 'registry' in locals() and registry['entries'] else None)
        report.update(status='HIKYUU_DAILY_RUN_STOPPED_REQUIRES_REVIEW',
                      production_writes=None if marker and marker.exists() else False,
                      do_not_rerun=bool(marker and marker.exists()),
                      failed_stage='stock_directory', error_type=type(exc).__name__, error=str(exc))
        raise DailyStageError(report) from exc
    finally:
        durable_json(output / 'report.json', report)


def main():
    """Read-only deployment check. The scheduled runner owns all write calls."""
    import contextlib
    import io
    from hikyuu_daily_incremental import auth_and_db
    from run_hikyuu_daily_incremental import daily_run_lock
    from hikyuu_daily_recovery import assert_no_unresolved_writes
    log = io.StringIO()
    try:
        with daily_run_lock(), contextlib.redirect_stdout(log), contextlib.redirect_stderr(log):
            assert_no_unresolved_writes(CONTROL)
            _, db = auth_and_db()
            result = sync(db, execute=False)
        print(json.dumps(dict(status='HIKYUU_AUTO_STOCK_DISCOVERY_CHECKED_NO_WRITES',
                              production_writes=False, candidates=result['candidates'],
                              held=result['held'], report_directory=result['report_directory'])))
        return 0
    except Exception as exc:
        report = exc.report if hasattr(exc, 'report') else dict(
            status='HIKYUU_AUTO_STOCK_DISCOVERY_CHECK_STOPPED_NO_WRITES',
            production_writes=False, error_type=type(exc).__name__, error=str(exc))
        print(json.dumps(report, ensure_ascii=False))
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
