"""Read-only acceptance contract for the first native TDX fund publication.

Expected totals come from immutable evidence, never from observed live counts.
Loading expectations is cheap; explicit payload audits separately rehash all
published fund data. Existing equity/index release chains remain unchanged.
"""
import hashlib
import json
from pathlib import Path

from hikyuu_daily_incremental import FIELDS, rowbinary_query, sha256_file
from test_qmt_isolated import BASE


ROOT = BASE / 'fund_tdx_import_20261021/through_20261020'
IMPORT_PLAN_SHA256 = '9eaa28a863d992a49d1406b77c9b8c5b51e815deea53025cd7cc64a07955cd56'
POLICY = 'HIKYUU_OFFICIAL_TDX_NATIVE_PERIODS_NO_LOCAL_AGGREGATION'
SUCCESS = 'HIKYUU_FUND_HISTORY_PUBLISHED_AND_FULLY_VERIFIED'
PERIOD_TABLES = dict(DAY='day_k', **{'1MIN': 'min_k', '5MIN': 'min5_k'},
                    WEEK='week_k', MONTH='month_k', QUARTER='quarter_k', YEAR='year_k',
                    **{'15MIN': 'min15_k', '30MIN': 'min30_k', '60MIN': 'min60_k'})
HELD = {('SZ', '159047'), ('SZ', '159089')}
MARKETS = ('BJ', 'SH', 'SZ')


def read(path):
    return json.loads(Path(path).read_text(encoding='utf-8'))


def scope(keys):
    import re
    keys = list(keys)
    if (not keys or len(keys) != len(set(keys)) or any(
            market not in MARKETS or not re.fullmatch('[0-9]{6}', code) for market, code in keys)):
        raise ValueError('Unsafe fund release identity scope')
    return '(' + ','.join("('"+market+"','"+code+"')" for market, code in keys) + ')'


def batch_path(name):
    path = (ROOT / name).resolve()
    if (not path.is_relative_to(ROOT.resolve()) or len(Path(name).parts) != 2
            or Path(name).parts[0] not in ('batches', 'publish-batches')):
        raise ValueError('Fund publication batch escaped its evidence directory')
    return path


def validate_publication(plan, report, imported):
    if (report.get('status') != SUCCESS or report.get('import_plan_sha256') != IMPORT_PLAN_SHA256
            or plan.get('import_plan_sha256') != IMPORT_PLAN_SHA256
            or plan.get('source_policy') != POLICY or report.get('source_policy') != POLICY
            or plan.get('completed_through') != '2026-10-20'
            or report.get('completed_through') != '2026-10-20'
            or report.get('protected_fingerprints_unchanged') is not True
            or int(report.get('client_sample_rows', 0)) <= 0
            or report.get('market_watermark_unchanged') is not True):
        raise ValueError('Fund publication acceptance receipt differs')
    if (report.get('funds') != 2159 or report.get('metadata_added') != 8
            or report.get('metadata_dates_aligned') != 1027):
        raise ValueError('Fund publication acceptance counts differ')
    periods = validate_plan(plan, imported)
    expected_uuids = {row['name']: row['uuid'] for row in imported['schema']['tables']}
    if report.get('live_uuids') != expected_uuids:
        raise ValueError('Formal tables were exchanged or replaced during fund publication')
    for name, item in periods.items():
        if report.get('periods', {}).get(name) != item['market_rowbinary']:
            raise ValueError('Fund period acceptance differs: ' + name)
    return periods


def validate_plan(plan, imported):
    if (plan.get('source_policy') != POLICY or plan.get('completed_through') != '2026-10-20'
            or plan.get('local_kline_aggregation_allowed') is not False
            or plan.get('import_plan_sha256') != IMPORT_PLAN_SHA256):
        raise ValueError('Fund publication policy differs')
    keys = [(row['market'], row['code']) for row in imported['identities']]
    published = [(row['market'], row['code']) for row in plan['identities']]
    if (len(keys) != 2161 or set(published) != set(keys)-HELD or len(published) != 2159
            or published != sorted(set(published))
            or {(row['market'], row['code']) for row in plan['held_metadata']} != HELD):
        raise ValueError('Fund publication identity set differs')
    if (plan.get('metadata_candidates') != imported['metadata_candidates']
            or len(plan['metadata_candidates']) != 8
            or plan.get('metadata_date_adjustments') != imported['metadata_date_adjustments']
            or len(plan['metadata_date_adjustments']) != 1027):
        raise ValueError('Fund metadata acceptance differs from the reviewed import plan')
    fields = ('market','code','name','type','valid','startDate','endDate')
    original = {(row['market'],row['code']):row for row in imported['identities'] if row['state']=='MATCHED'}
    before = {(row['market'],row['code']):row for row in plan['metadata_before']}
    if len(before) != len(plan['metadata_before']) or set(before) != set(original):
        raise ValueError('Fund metadata before-image scope differs')
    for key, row in before.items():
        source = original[key]
        if (set(row) != set(fields) or row['name'] != source['name'] or row['type'] != source['target_type']
                or row['valid'] != 1 or row['startDate'] != source['target_start_date']):
            raise ValueError('Fund metadata before-image differs from captured directory')
    after = {key:dict(row) for key,row in before.items()}
    for row in plan['metadata_date_adjustments']:
        key = row['market'],row['code']
        if after[key]['startDate'] != row['current_startDate']:
            raise ValueError('Fund date before-image differs')
        after[key]['startDate'] = row['proposed_startDate']
    for row in plan['metadata_candidates']:
        after[(row['market'],row['code'])] = {field:row[field] for field in fields}
    if plan['metadata_after'] != [after[key] for key in sorted(after)]:
        raise ValueError('Fund metadata after-image has unreviewed changes')
    periods = {row['name']: row for row in plan['periods']}
    if len(periods) != 10 or set(periods) != set(PERIOD_TABLES):
        raise ValueError('Fund publication period scope differs')
    imported_periods = {row['name']: row for row in imported['periods']}
    for name, item in periods.items():
        if (item['target_table'] != PERIOD_TABLES[name]
                or item['stage_table'] != imported_periods[name]['stage_table']
                or set(item['market_rowbinary']) != set(MARKETS)):
            raise ValueError('Fund period acceptance differs: ' + name)
        observed = []
        for batch in item['batches']:
            batch_path(batch['file'])
            batch_keys = {(row['market'], row['code']) for row in batch['identities']}
            if not batch_keys or not batch_keys <= set(published):
                raise ValueError('Fund publication batch has an unapproved identity')
            observed.extend((row['market'], row['code']) for row in batch['identities'])
        if sorted(observed) != published:
            raise ValueError('Fund publication batch coverage is missing or overlapping')
        for market in MARKETS:
            expected = item['market_rowbinary'][market]
            group = [batch for batch in item['batches'] if batch['market'] == market]
            if (int(expected['rows']) != sum(batch['rows'] for batch in group)
                    or int(expected['bytes']) != sum(batch['bytes'] for batch in group)
                    or expected['bytes'] != expected['rows']*(44 if name == 'DAY' else 46)):
                raise ValueError('Fund market counts differ from fixed batch receipts')
    return periods


def load_fund_release(required=False):
    path = ROOT / 'publish.json'
    if not path.is_file():
        if required:
            raise ValueError('No verified fund publication receipt found')
        return None
    report = read(path)
    if sha256_file(ROOT / 'plan.json') != IMPORT_PLAN_SHA256:
        raise ValueError('Reviewed fund import plan changed')
    imported = read(ROOT / 'plan.json')
    if sha256_file(ROOT / 'publication-plan.json') != report.get('publication_plan_sha256'):
        raise ValueError('Fund publication plan hash differs')
    plan = read(ROOT / 'publication-plan.json')
    periods = validate_publication(plan, report, imported)
    return dict(plan=plan, receipt=report, periods=periods, schema=imported['schema'])


def apply_fund_expectations(expected, release):
    if release is None:
        return expected
    result = {table: dict(values) for table, values in expected.items()}
    if 'hku_base.stock' in result:
        for row in release['plan']['metadata_candidates']:
            result['hku_base.stock'][row['market']] += 1
    from hikyuu_fund_daily import accepted
    daily = accepted(release)
    for name, item in release['periods'].items():
        table = 'hku_data.' + item['target_table']
        if table in result:
            for market in MARKETS:
                result[table][market] += (item['market_rowbinary'][market]['rows']
                                          + daily['totals'][name][market])
    return result


def verify_fund_targets(db, release, *, extension_verified=False):
    if release is None:
        return {}
    from hikyuu_fund_daily import accepted, verify_targets
    from hikyuu_fund_daily_source import baseline_edge
    from hikyuu_extended_history import baseline_query, count as extended_count
    if not extension_verified:
        from hikyuu_extended_history import verify_targets as verify_extension
        verify_extension(db)
    daily = accepted(release)
    plan = release['plan']
    keys = [(row['market'], row['code']) for row in plan['identities']]
    uuids = {row['name']: row['uuid'] for row in db.rows(
        "SELECT name,uuid FROM system.tables WHERE database='hku_data' AND name IN ("
        + ','.join("'"+name+"'" for name in PERIOD_TABLES.values()) + ')')}
    if uuids != release['receipt']['live_uuids']:
        raise ValueError('Fund formal table identity differs from accepted publication')
    result = {}
    for name, item in release['periods'].items():
        for market in MARKETS:
            selected = [key for key in keys if key[0] == market]
            expected = item['market_rowbinary'][market]
            limit = (" AND date<toDateTime('"+baseline_edge(name).isoformat()+" 00:00:00')"
                     if daily['entries'] else '')
            actual = baseline_query(
                db, 'SELECT '+','.join(FIELDS)+' FROM hku_data.'+item['target_table']
                + ' WHERE (market,code) IN '+scope(selected)+limit+' ORDER BY market,code,date', name,
                original=rowbinary_query
            ) if selected else dict(bytes=0, sha256=hashlib.sha256(b'').hexdigest())
            if actual != {key: expected[key] for key in ('bytes', 'sha256')}:
                raise ValueError('Accepted fund payload differs: '+name+' '+market)
        result[name] = sum(row['rows'] for row in item['market_rowbinary'].values())
        result[name] += extended_count(name,kind='FUND')
    if daily['entries']:
        verify_targets(db,release,progress=daily)
        for name in result:
            result[name] += sum(daily['totals'][name].values())
    return result
