"""Validate accepted Hikyuu daily publish artifacts and derive live expectations."""
from collections import Counter
import hashlib
import json
from pathlib import Path

from hikyuu_daily_incremental import (
    BOUNDARY, CONTROL, DIRECT_PERIODS, enabled_periods, equity_target_state,
    index_target_state, load_plan as load_daily_plan, load_registry,
    schema_snapshot, sha256_file, stock_target_state)
from sync_hikyuu_daily_reference_updates import (
    checked_file, load_plan as load_reference_plan)
from sync_hikyuu_daily_stock_metadata import load_plan as load_stock_plan


MARKETS = ('BJ', 'SH', 'SZ')
BASE_PERIOD_TABLES = {
    'DAY': 'hku_data.day_k', '1MIN': 'hku_data.min_k',
    '5MIN': 'hku_data.min5_k'}
PERIOD_TABLES = {
    **BASE_PERIOD_TABLES,
    'WEEK': 'hku_data.week_k', 'MONTH': 'hku_data.month_k',
    'QUARTER': 'hku_data.quarter_k', 'YEAR': 'hku_data.year_k',
    '15MIN': 'hku_data.min15_k', '30MIN': 'hku_data.min30_k',
    '60MIN': 'hku_data.min60_k'}
TDX_REPAIR_ROOT = CONTROL / 'tdx-equity-repair-20261017'
TDX_POLICY = 'HIKYUU_OFFICIAL_TDX_ALL_KLINES'


def read_json(path):
    return json.loads(Path(path).read_text(encoding='utf-8'))


def find_plan(root, plan_sha256, loader):
    matches = []
    for report_path in Path(root).glob('run_*/report.json'):
        try:
            report = read_json(report_path)
        except (OSError, ValueError):
            continue
        if report.get('plan_sha256') == plan_sha256:
            plan, receipt = loader(report_path.parent)
            if receipt.get('plan_sha256') != plan_sha256:
                raise ValueError('Plan SHA256 receipt changed: ' + str(report_path.parent))
            matches.append((report_path.parent.resolve(), plan, receipt))
    if len(matches) != 1:
        raise ValueError('Expected exactly one plan for SHA256 ' + str(plan_sha256))
    return matches[0]


def planned_steps(plan):
    result = {}
    for period in plan['periods']:
        name = period['name']
        stock_items = (period['equity']['files']
                       if plan.get('schema_version') == 2
                       else period['stock_days'])
        for item in stock_items:
            key = (name, item['day'], 'equity')
            rows = (item['rows'] if plan.get('schema_version') == 2
                    else item['source_checks']['rows'])
            if (key in result or isinstance(rows, bool)
                    or not isinstance(rows, int) or rows < 0):
                raise ValueError('Daily plan step is invalid or duplicated')
            result[key] = rows
        for item in period['index']['files']:
            key = (name, item['day'], 'index')
            rows = item['rows']
            if (key in result or isinstance(rows, bool)
                    or not isinstance(rows, int) or rows < 0):
                raise ValueError('Daily plan step is invalid or duplicated')
            result[key] = rows
    return result


def validate_daily_publish(plan, plan_receipt, publish_directory):
    publish_directory = Path(publish_directory).resolve()
    report = read_json(publish_directory / 'report.json')
    receipts = read_json(publish_directory / 'step-receipts.json')
    dates = plan.get('accepted_dates', [])
    expected = planned_steps(plan)
    actual = {}
    for row in receipts:
        key = (row.get('period'), row.get('day'), row.get('kind'))
        if (key in actual or row.get('result') not in {'INSERTED', 'REUSED'}
                or isinstance(row.get('rows'), bool)
                or not isinstance(row.get('rows'), int)
                or row['rows'] < 0):
            raise ValueError('Daily step receipt is invalid or duplicated')
        actual[key] = row['rows']
    latest = max(dates) if dates else None
    market_last_date = report.get('market_last_date', {})
    totals = release_totals(plan)
    period_totals = {
        name: {'stock_rows': detail['stock_rows'],
               'index_rows': detail['index_rows'],
               **({'equity_clock_variant_sessions': detail['equity_clock_variant_sessions']}
                  if detail.get('equity_clock_variant_sessions') else {})}
        for name, detail in totals.items()}
    source_contract_ok = (
        plan.get('schema_version') == 1
        or (plan.get('schema_version') == 2
            and plan.get('source_policy') == 'HIKYUU_OFFICIAL_TDX_ALL_KLINES'))
    if (not source_contract_ok
            or plan.get('status') != 'HIKYUU_DAILY_PLAN_READY_NO_WRITES'
            or plan.get('metadata', {}).get('ready') is not True
            or plan.get('conflicts') or dates != sorted(set(dates))
            or not dates or dates[0] <= BOUNDARY.isoformat()
            or report.get('status') != 'HIKYUU_DAILY_PUBLISHED_AND_EXACTLY_VERIFIED'
            or (plan.get('schema_version') == 2 and report.get('source_policy')
                != 'HIKYUU_OFFICIAL_TDX_ALL_KLINES')
            or not isinstance(report.get('production_writes'), bool)
            or report.get('report_directory') != str(publish_directory)
            or report.get('plan_sha256') != plan_receipt.get('plan_sha256')
            or report.get('accepted_dates') != dates
            or report.get('periods') != period_totals
            or int(report.get('completed_steps', -1)) != len(expected)
            or int(report.get('inserted_steps', -1))
               + int(report.get('reused_steps', -1)) != len(expected)
            or int(report.get('client_sample_rows', 0)) <= 0
            or set(market_last_date) != set(MARKETS)
            or any(int(value) < int(latest.replace('-', ''))
                   for value in market_last_date.values())
            or actual != expected):
        raise ValueError('Daily publish receipt differs from its pinned plan')
    return report, receipts


def release_totals(plan):
    result = {}
    for period in plan['periods']:
        if period['name'] in result:
            raise ValueError('Duplicate daily period in published plan')
        stock = Counter()
        index = Counter()
        if plan.get('schema_version') == 2:
            for day in period['equity']['files']:
                rows_by_market = {market: int(rows)
                                  for market, rows in day['rows_by_market'].items()}
                if sum(rows_by_market.values()) != int(day['rows']):
                    raise ValueError('Daily equity market count differs')
                stock.update(rows_by_market)
        else:
            for day in period['stock_days']:
                markets = [row['market'] for row in day['source_signature']]
                if (len(markets) != len(set(markets))
                        or set(markets) - set(MARKETS)):
                    raise ValueError('Daily stock signature market scope differs')
                signature_rows = sum(int(row['rows'])
                                     for row in day['source_signature'])
                if signature_rows != int(day['source_checks']['rows']):
                    raise ValueError('Daily stock signature count differs')
                stock.update({row['market']: int(row['rows'])
                              for row in day['source_signature']})
        for item in period['index']['files']:
            rows_by_market = {market: int(rows)
                              for market, rows in item['rows_by_market'].items()}
            if sum(rows_by_market.values()) != int(item['rows']):
                raise ValueError('Daily index market count differs')
            index.update(rows_by_market)
        if set(stock) - set(MARKETS) or set(index) - set(MARKETS):
            raise ValueError('Unexpected market in daily release')
        result[period['name']] = {
            'stock_rows_by_market': {market: stock[market] for market in MARKETS},
            'index_rows_by_market': {market: index[market] for market in MARKETS},
            'stock_rows': sum(stock.values()), 'index_rows': sum(index.values()),
            'index_exceptions': int(period['index']['exception_rows']),
        }
        variants = period.get('equity', {}).get('session_clock_variants', [])
        if variants:
            result[period['name']]['equity_clock_variant_sessions'] = len(variants)
    if set(result) not in (set(BASE_PERIOD_TABLES), set(DIRECT_PERIODS)):
        raise ValueError('Accepted daily period set changed')
    return result


def aggregate_releases(releases, publish_reports):
    ordered = sorted(releases.values(), key=lambda item: (
        min(item['plan']['accepted_dates']), item['plan_receipt']['plan_sha256']))
    dates = set()
    totals = {name: {
        'stock_rows_by_market': {market: 0 for market in MARKETS},
        'index_rows_by_market': {market: 0 for market in MARKETS},
        'stock_rows': 0, 'index_rows': 0, 'index_exceptions': 0,
    } for name in PERIOD_TABLES}
    verified_steps = 0
    for release in ordered:
        plan_dates = set(release['plan']['accepted_dates'])
        if dates & plan_dates:
            raise ValueError('Different accepted daily plans overlap dates')
        dates.update(plan_dates)
        verified_steps += len(planned_steps(release['plan']))
        for name, detail in release['totals'].items():
            for market in MARKETS:
                totals[name]['stock_rows_by_market'][market] += (
                    detail['stock_rows_by_market'][market])
                totals[name]['index_rows_by_market'][market] += (
                    detail['index_rows_by_market'][market])
            for field in ('stock_rows', 'index_rows', 'index_exceptions'):
                totals[name][field] += detail[field]
            variants = int(detail.get('equity_clock_variant_sessions', 0))
            if variants:
                totals[name]['equity_clock_variant_sessions'] = (
                    totals[name].get('equity_clock_variant_sessions', 0) + variants)
    return dict(
        releases=ordered, dates=sorted(dates), totals=totals,
        verified_steps=verified_steps, publish_reports=publish_reports,
        plan_sha256s=[item['plan_receipt']['plan_sha256'] for item in ordered])


def load_tdx_equity_repair(required=False):
    """Load the exact post-publish TDX replacement receipt, when present."""
    receipt_path = TDX_REPAIR_ROOT / 'switch.json'
    if not receipt_path.exists():
        if required:
            raise ValueError('Verified daily TDX equity repair receipt is absent')
        return None
    receipt = read_json(receipt_path)
    directory = Path(receipt.get('plan_directory', '')).resolve()
    try:
        directory.relative_to(TDX_REPAIR_ROOT.resolve())
    except ValueError as exc:
        raise ValueError('TDX repair plan is outside its control directory') from exc
    plan_path = directory / 'plan.json'
    raw = plan_path.read_bytes()
    if (receipt.get('status')
            != 'HIKYUU_DAILY_TDX_EQUITY_REPAIRED_AND_EXACTLY_VERIFIED'
            or receipt.get('production_writes') is not True
            or receipt.get('source_policy') != TDX_POLICY
            or receipt.get('accepted_dates') != [
                '2026-10-12', '2026-10-13', '2026-10-14',
                '2026-10-15', '2026-10-16']
            or receipt.get('plan_sha256') != hashlib.sha256(raw).hexdigest()
            or not isinstance(receipt.get('live_schema_sha256'), str)
            or len(receipt['live_schema_sha256']) != 64
            or set(receipt.get('live_uuids', {})) != {'day_k', 'min_k', 'min5_k'}
            or set(receipt.get('backup_uuids', {})) != {'day_k', 'min_k', 'min5_k'}
            or any(not isinstance(value, str) or len(value) != 36
                   for value in receipt.get('live_uuids', {}).values())
            or any(not isinstance(value, str) or len(value) != 36
                   for value in receipt.get('backup_uuids', {}).values())
            or int(receipt.get('client_sample_rows', 0)) <= 0):
        raise ValueError('Daily TDX equity repair receipt differs')
    plan = json.loads(raw)
    if (plan.get('source_policy') != TDX_POLICY
            or plan.get('accepted_dates') != receipt['accepted_dates']
            or set(item['name'] for item in plan.get('periods', []))
            != set(BASE_PERIOD_TABLES)):
        raise ValueError('Daily TDX equity repair plan differs')
    for period in plan['periods']:
        expected = receipt.get('periods', {}).get(period['name'], {})
        if (expected.get('target_table') != period['target_table']
                or expected.get('backup_table')
                != 'hku_data.' + period['shadow_table']
                or expected.get('source_rows') != period['source_rows']
                or expected.get('source_rows_by_market')
                != period['source_rows_by_market']
                or expected.get('desired_rows_by_market')
                != period['desired_rows_by_market']):
            raise ValueError('Daily TDX equity repair period receipt differs')
        for group in ('source_files', 'preserved_files'):
            for item in period[group]:
                path = (directory / item['file']).resolve()
                try:
                    path.relative_to(directory)
                except ValueError as exc:
                    raise ValueError('TDX repair input is outside its plan') from exc
                if (not path.is_file() or path.stat().st_size != item['bytes']
                        or sha256_file(path) != item['sha256']):
                    raise ValueError('Daily TDX repair input file changed')
    return dict(plan=plan, receipt=receipt, plan_directory=directory)


def apply_tdx_equity_repair(release, repair):
    if repair is None:
        return release
    dates = repair['plan']['accepted_dates']
    matches = [item for item in release['releases']
               if item['plan'].get('schema_version') == 1
               and item['plan']['accepted_dates'] == dates]
    if len(matches) != 1:
        raise ValueError('TDX repair does not cover exactly one legacy release')
    accepted = matches[0]
    accepted['equity_repair'] = repair
    by_name = {item['name']: item for item in repair['plan']['periods']}
    if set(by_name) != set(BASE_PERIOD_TABLES):
        raise ValueError('TDX repair period scope differs')
    for name in BASE_PERIOD_TABLES:
        old = accepted['totals'][name]
        new = by_name[name]
        for market in MARKETS:
            release['totals'][name]['stock_rows_by_market'][market] += (
                int(new['source_rows_by_market'][market])
                - int(old['stock_rows_by_market'][market]))
        release['totals'][name]['stock_rows'] += (
            int(new['source_rows']) - int(old['stock_rows']))
        accepted['totals'][name] = dict(
            old, stock_rows=int(new['source_rows']),
            stock_rows_by_market={market: int(new['source_rows_by_market'][market])
                                  for market in MARKETS})
    release['tdx_equity_repair'] = repair
    return release


def accepted_daily_release(required=True):
    releases = {}
    publish_reports = 0
    for report_path in (CONTROL / 'publishes').glob('run_*/report.json'):
        try:
            report = read_json(report_path)
        except (OSError, ValueError):
            continue
        if report.get('status') != 'HIKYUU_DAILY_PUBLISHED_AND_EXACTLY_VERIFIED':
            continue
        plan_directory, plan, receipt = find_plan(
            CONTROL / 'plans', report.get('plan_sha256'), load_daily_plan)
        validated, steps = validate_daily_publish(plan, receipt, report_path.parent)
        publish_reports += 1
        plan_sha = receipt['plan_sha256']
        value = dict(plan_directory=plan_directory, plan=plan,
                     plan_receipt=receipt,
                     publish_directory=report_path.parent.resolve(),
                     publish_report=validated, step_receipts=steps,
                     totals=release_totals(plan),
                     publish_mtime=report_path.stat().st_mtime_ns)
        previous = releases.get(plan_sha)
        if previous and (previous['plan_directory'] != plan_directory
                         or previous['plan'] != plan):
            raise ValueError('One daily plan SHA256 resolved to different plans')
        if previous is None or value['publish_mtime'] > previous['publish_mtime']:
            releases[plan_sha] = value
    if not releases:
        if not required:
            return None
        raise ValueError('No fully verified daily publish receipt found')
    return apply_tdx_equity_repair(
        aggregate_releases(releases, publish_reports),
        load_tdx_equity_repair(required=False))


def latest_daily_release():
    """Compatibility alias returning the complete accepted release chain."""
    return accepted_daily_release()


def verify_daily_targets(db, release):
    from replace_index_klines_with_tdx import replacement_receipt

    dates = release['dates']
    latest = max(dates)
    periods = enabled_periods(load_registry())
    by_name = {period['name']: period for period in periods}
    index_replacement = replacement_receipt(required=False)
    replacement_through = (index_replacement['receipt'].get('captured_through')
                           if index_replacement else None)
    verified = 0
    for accepted in release['releases']:
        plan = accepted['plan']
        planned_names = {period['name'] for period in plan['periods']}
        if (planned_names not in (set(BASE_PERIOD_TABLES), set(DIRECT_PERIODS))
                or not planned_names.issubset(by_name)):
            raise ValueError('Published daily period set is no longer supported')
        planned_registry = [by_name[item['name']] for item in plan['periods']]
        schema_sha = schema_snapshot(db, planned_registry)['sha256']
        repair = accepted.get('equity_repair')
        expected_schema = (
            index_replacement['receipt']['live_schema_sha256']
            if index_replacement and planned_names == set(BASE_PERIOD_TABLES) else
            repair['receipt']['live_schema_sha256']
            if repair else plan['schema']['sha256'])
        if schema_sha != expected_schema:
            raise ValueError('Daily target schema differs from published plan')
        for planned in plan['periods']:
            period = by_name[planned['name']]
            if repair:
                repaired = next(item for item in repair['plan']['periods']
                                if item['name'] == planned['name'])
                for item in repaired['source_files']:
                    if equity_target_state(
                            db, period, item['day'], item,accepted_audit=True)['state'] != 'EXACT':
                        raise ValueError('Repaired daily TDX equity batch differs')
                    verified += 1
            elif plan.get('schema_version') == 2:
                for item in planned['equity']['files']:
                    if equity_target_state(
                            db, period, item['day'], item,accepted_audit=True)['state'] != 'EXACT':
                        raise ValueError('Published daily TDX equity batch differs')
                    verified += 1
            else:
                for item in planned['stock_days']:
                    if stock_target_state(db, period, item['day'],
                                          item['source_signature'])['state'] != 'EXACT':
                        raise ValueError('Published legacy daily stock batch differs')
                    verified += 1
            for item in planned['index']['files']:
                # A completed full-index replacement supersedes the older
                # per-day index receipt.  Its target-wide payload is verified
                # separately by the final and provenance audits.
                superseded = (index_replacement is not None
                              and planned['name'] in BASE_PERIOD_TABLES
                              and replacement_through is not None
                              and item['day'] <= replacement_through)
                if (not superseded and index_target_state(
                            db, period, item['day'], item,accepted_audit=True)['state'] != 'EXACT'):
                    raise ValueError('Published daily index batch differs')
                verified += 1
    watermarks = db.rows("SELECT market,lastDate FROM hku_base.market "
                         "WHERE market IN ('BJ','SH','SZ') ORDER BY market")
    actual = {row['market']: int(row['lastDate']) for row in watermarks}
    expected_last = int(latest.replace('-', ''))
    if set(actual) != set(MARKETS) or any(value != expected_last
                                         for value in actual.values()):
        raise ValueError('Market lastDate differs from accepted daily release')
    if verified != release['verified_steps']:
        raise ValueError('Verified daily step count differs from release chain')
    return dict(through=latest, dates=len(dates), releases=len(release['releases']),
                verified_steps=verified, plan_sha256s=release['plan_sha256s'],
                market_last_date=actual, periods=release['totals'])


def latest_reference_counts():
    candidates = []
    root = CONTROL / 'reference-updates' / 'plans'
    for publish_path in root.glob('run_*/publish.json'):
        try:
            publish = read_json(publish_path)
        except (OSError, ValueError):
            continue
        if publish.get('status') != ('HIKYUU_DAILY_REFERENCE_UPDATES_'
                                     'PUBLISHED_AND_EXACTLY_VERIFIED'):
            continue
        plan, receipt = load_reference_plan(publish_path.parent)
        if publish.get('plan_sha256') != receipt.get('plan_sha256'):
            raise ValueError('Reference publish plan SHA256 differs')
        weights = Counter()
        for market in MARKETS:
            value = plan['weights'][market]
            rows = checked_file(value['source_file'], value['source_sha256'],
                                value['source_rows'])
            weights[market] = len(rows)
        finance = plan['finance']
        finance_rows = checked_file(finance['desired_file'], finance['desired_sha256'],
                                    finance['desired_rows'])
        finance_counts = Counter(row['market'] for row in finance_rows)
        if (dict(weights) != publish.get('weight_rows_by_market')
                or len(finance_rows) != int(publish.get('finance_rows', -1))):
            raise ValueError('Reference publish counts differ from pinned plan')
        candidates.append((publish_path.stat().st_mtime_ns,
                           {'hku_base.stkweight': dict(weights),
                            'hku_base.stkfinance': {
                                market: finance_counts[market] for market in MARKETS}}))
    if not candidates:
        raise ValueError('No fully verified reference publish receipt found')
    return max(candidates, key=lambda item: item[0])[1]


def published_stock_additions():
    additions = {}
    plan_root = CONTROL / 'stock-metadata-plans'
    publish_root = CONTROL / 'stock-metadata-publishes'
    for report_path in publish_root.glob('run_*/report.json'):
        try:
            report = read_json(report_path)
        except (OSError, ValueError):
            continue
        if report.get('status') != ('HIKYUU_DAILY_STOCK_METADATA_'
                                    'PUBLISHED_AND_EXACTLY_VERIFIED'):
            continue
        _, plan, receipt = find_plan(
            plan_root, report.get('plan_sha256'), load_stock_plan)
        target = plan.get('observation', {}).get('target', [])
        if len(plan.get('approvals', [])) != len(target):
            raise ValueError('Stock metadata approval and target lengths differ')
        missing = [row for row, state in zip(
            plan['approvals'], target)
                   if state['state'] == 'MISSING']
        if (len(missing) != int(report.get('inserted_rows', -1))
                or receipt.get('plan_sha256') != report.get('plan_sha256')):
            raise ValueError('Stock metadata publish differs from pinned plan')
        for row in missing:
            key = (row['market'], row['code'])
            if key in additions and additions[key] != row:
                raise ValueError('Conflicting accepted stock metadata addition')
            additions[key] = row
    if not additions:
        raise ValueError('No verified daily stock metadata addition found')
    return additions


def accepted_expectations(base_expected):
    from replace_index_klines_with_tdx import replacement_receipt
    from hikyuu_fund_release import apply_fund_expectations, load_fund_release

    expected = {table: dict(rows) for table, rows in base_expected.items()}
    release = accepted_daily_release()
    for key in published_stock_additions():
        expected['hku_base.stock'][key[0]] += 1
    expected.update(latest_reference_counts())
    for period, detail in release['totals'].items():
        table = PERIOD_TABLES[period]
        if table not in expected:
            continue
        for market in MARKETS:
            expected[table][market] += (detail['stock_rows_by_market'][market]
                                        + detail['index_rows_by_market'][market])
    replacement = replacement_receipt(required=False)
    if replacement:
        periods = replacement['receipt']['periods']
        for period, table in BASE_PERIOD_TABLES.items():
            detail = periods[period]
            for market in MARKETS:
                expected[table][market] += (
                    int(detail['source_rows_by_market'][market])
                    - int(detail['old_index_rows_by_market'][market]))
    from hikyuu_extended_history import apply_expectations
    return apply_expectations(apply_fund_expectations(expected, load_fund_release())), release
