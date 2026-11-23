"""Review pinned append-only candidates, differences and data-start proposals.

Reads artifacts and TDX only. No ClickHouse connection, table mutation or timer
change. Numeric tolerances below classify evidence; they never alter values.
"""
from collections import Counter
import argparse
import gzip
import json
import math
from pathlib import Path
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT/'historical/hikyuu/migration'))

from prepare_hikyuu_tdx_extended_additions import CONTROL as PLAN_ROOT, SUCCESS as PLAN_SUCCESS
from hikyuu_daily_incremental import bar_stamp, durable_json, sha256_file, stamp_day
from prepare_hikyuu_direct_tdx_backfill import current_api, close_apis
from probe_index_kline_feasibility import MARKETS
from test_qmt_isolated import BASE

CONTROL = BASE/'tdx_extended_review_20261022'
FIELDS = ('date', 'open', 'high', 'low', 'close', 'amount', 'volume')
SUCCESS = 'HIKYUU_TDX_EXTENDED_EVIDENCE_REVIEWED_NO_WRITES'


def read(path):
    return json.loads(Path(path).read_text(encoding='utf-8'))


def load_plan(directory, expected):
    directory = Path(directory).resolve()
    if directory.parent != PLAN_ROOT.resolve() or not directory.name.startswith('run_'):
        raise ValueError('Plan is outside its evidence root')
    report, plan = read(directory/'report.json'), read(directory/'plan.json')
    if (sha256_file(directory/'plan.json') != expected or report.get('plan_sha256') != expected
            or report.get('status') != PLAN_SUCCESS or report.get('production_writes') is not False
            or plan.get('action') != 'ADD_MISSING_KEYS_KEEP_ALL_EXISTING_VALUES'
            or plan.get('automatic_publication_allowed') is not False):
        raise ValueError('Reviewed append-only plan or acceptance hash differs')
    missing = 0
    for batch in plan['batches']:
        path = (directory/batch['file']).resolve()
        if path.parent != directory/'candidates' or path.suffix != '.rowbinary':
            raise ValueError('Candidate escaped its dedicated directory')
        if path.stat().st_size != batch['bytes'] or sha256_file(path) != batch['sha256']:
            raise ValueError('Candidate file changed')
        if batch['bytes'] != batch['missing']*(44 if batch['period']=='DAY' else 46):
            raise ValueError('Candidate byte count differs')
        missing += batch['missing']
    if missing != report['missing_rows']:
        raise ValueError('Candidate total differs from accepted comparison')
    return plan, report


def difference_profile(source, live):
    if len(source)!=7 or len(live)!=7 or source[0]!=live[0]:
        raise ValueError('Conflict payload identity/date width differs')
    deltas = {FIELDS[index]:int(source[index])-int(live[index]) for index in range(1,7)
              if int(source[index])!=int(live[index])}
    prices = [abs(deltas.get(field, 0)) for field in FIELDS[1:5]]
    if not deltas:
        raise ValueError('Conflict payloads are identical')
    category = ('TURNOVER_ONLY' if not any(prices) else
                'PRICE_DELTA_AT_MOST_ONE_STORED_UNIT' if max(prices)<=1 else
                'PRICE_DELTA_ABOVE_ONE_STORED_UNIT')
    return category, deltas


def review_conflicts(path, plan):
    groups, counts = {}, Counter()
    scope = {(row['market'], row['code']):row['kind'] for row in plan['scope']}
    with gzip.open(path, 'rt', encoding='utf-8') as stream:
        for line in stream:
            row = json.loads(line)
            if (scope.get((row['market'], row['code'])) != row['kind']
                    or row['action'] != 'KEEP_EXISTING_NO_OVERWRITE'):
                raise ValueError('Conflict review identity or action changed')
            key = row['period'], row['kind']
            if row['kind'] not in plan['periods'].get(row['period'], {}):
                raise ValueError('Conflict period or kind is outside the pinned plan')
            group = groups.setdefault(key, dict(rows=0, categories=Counter(), fields={},
                source_window=Counter(), examples=[]))
            counts[key] += 1
            group['rows'] += 1
            if len(row['live']) != 1:
                group['categories']['LIVE_DUPLICATE_MULTIPLICITY'] += 1
                continue
            source, live = row['source'], row['live'][0]
            category, deltas = difference_profile(source, live)
            group['categories'][category] += 1
            window = ('HISTORICAL_QMT_ALLOWED_DATE_WINDOW' if key==('DAY','EQUITY') and
                      '2024-03-07'<=row['date']<='2026-10-09'
                      else 'LATER_OR_NON_QMT_WINDOW')
            group['source_window'][window] += 1
            for index, field in enumerate(FIELDS[1:], 1):
                if field not in deltas:
                    continue
                value = abs(deltas[field])
                stats = group['fields'].setdefault(field, dict(changed=0, abs_le_one=0,
                    abs_le_ten=0, within_ten_ppm=0, max_abs_delta=0, source_times_100_equals_live=0,
                    live_times_100_equals_source=0))
                stats['changed'] += 1
                stats['abs_le_one'] += value<=1
                stats['abs_le_ten'] += value<=10
                stats['max_abs_delta'] = max(stats['max_abs_delta'], value)
                stats['within_ten_ppm'] += value*1000000 <= 10*max(abs(source[index]), abs(live[index]))
                stats['source_times_100_equals_live'] += source[index]>0 and source[index]*100==live[index]
                stats['live_times_100_equals_source'] += live[index]>0 and live[index]*100==source[index]
            if len(group['examples'])<3 and not any(item['category']==category for item in group['examples']):
                group['examples'].append(dict(market=row['market'], code=row['code'], date=row['date'],
                    category=category, deltas=deltas, source=source, live=live))
    for period, kinds in plan['periods'].items():
        for kind, summary in kinds.items():
            if counts[(period,kind)] != summary['conflicting']:
                raise ValueError('Conflict detail count differs from pinned plan')
    return [dict(period=period, kind=kind, **groups[(period,kind)]) for period,kind in sorted(groups)]


def review_metadata(path, plan):
    scope = {(row['market'], row['code']):row for row in plan['scope']}
    before = {(row['market'], row['code']):row for row in plan['metadata_before']}
    expected = {(batch['period'], row['market'], row['code']):row
                for batch in plan['batches'] for row in batch['identities']}
    seen, totals, proposals, held, tails = set(), Counter(), [], [], []
    with gzip.open(path, 'rt', encoding='utf-8') as stream:
        for line in stream:
            row = json.loads(line)
            key = row['market'], row['code']
            triple = row['period'], *key
            proof = expected.get(triple)
            if (triple in seen or proof is None or scope[key]['kind'] != row['kind']
                    or proof['live_before_sha256'] != row['live_before_sha256']
                    or proof['live_rows'] != row['live_rows']):
                raise ValueError('Comparison detail differs from pinned identity proof')
            seen.add(triple)
            totals['missing'] += row['missing']
            totals['conflicting'] += row['conflicting']
            if row['period'] != 'DAY':
                continue
            if row['source_behind_live'] or row['source_empty_with_live']:
                tails.append(dict(**{field:row[field] for field in (
                    'market','code','kind','source_first','source_last','live_first','live_last',
                    'source_behind_live','source_empty_with_live')}, name=scope[key]['name']))
            if not row['missing_first']:
                continue
            # Hikyuu's official update_stock_info derives startDate from stored
            # DAY minimum, rather than claiming that this is a listing date.
            new_start = min(value for value in (row['missing_first'], row['live_first']) if value)
            compact = int(new_start.replace('-', ''))
            current = before[key]
            if compact < int(current['startDate']):
                proposed = dict(current, startDate=compact)
                entry = dict(market=key[0], code=key[1], kind=row['kind'], before=current, proposed=proposed,
                    basis='MINIMUM_STORED_DAY_AFTER_APPEND_NOT_AN_IPO_ASSERTION')
                if current['valid']==1:
                    proposals.append(entry)
                else:
                    held.append(dict(entry, reason='INACTIVE_METADATA_REQUIRES_SEPARATE_REVIEW'))
    if set(expected)!=seen:
        raise ValueError('Comparison detail is incomplete')
    wanted_missing = sum(batch['missing'] for batch in plan['batches'])
    wanted_conflicting = sum(item['conflicting'] for kinds in plan['periods'].values() for item in kinds.values())
    if totals['missing']!=wanted_missing or totals['conflicting']!=wanted_conflicting:
        raise ValueError('Comparison detail totals differ')
    return proposals, held, tails


def inspect_latest(api, identity, cutoff):
    getter = api.get_index_bars if identity.get('kind')=='INDEX' else api.get_security_bars
    bars = getter(9, MARKETS[identity['market']], identity['code'], 0, 800)
    if not isinstance(bars, list):
        raise ConnectionError('Latest source returned a non-list')
    if not bars:
        return dict(identity, status='SOURCE_EMPTY', latest=None)
    stamps = [bar_stamp('DAY', bar) for bar in bars]
    if stamps!=sorted(set(stamps)):
        raise ValueError('Latest native page is unordered or duplicate')
    last = bars[-1]
    numbers = [float(last[key]) for key in ('open','high','low','close','amount','vol')]
    if not all(math.isfinite(value) for value in numbers) or min(numbers)<0:
        raise ValueError('Latest native page has invalid values')
    eligible = [stamp for stamp in stamps if stamp_day(stamp)<=cutoff]
    return dict(identity, status='NATIVE_LATEST_PAGE_READ', latest=stamp_day(stamps[-1]),
                last_on_or_before_capture_cutoff=stamp_day(max(eligible)) if eligible else None,
                encoded_zero_turnover=int(numbers[4])==0 and int(numbers[5]*1000)==0,
                flat_ohlc=len(set(numbers[:4]))==1, raw_latest=last)


def run(directory, expected, output):
    directory = Path(directory).resolve()
    plan, report = load_plan(directory, expected)
    profiles = review_conflicts(directory/'conflicts.jsonl.gz', plan)
    proposals, held, tails = review_metadata(directory/'comparisons.jsonl.gz', plan)
    durable_json(output/'conflict-profiles.json', profiles)
    durable_json(output/'metadata-data-start-proposals.json', dict(proposals=proposals, held=held))
    durable_json(output/'source-tail-review.json', tails)
    fresh = []
    try:
        for identity in tails:
            api = None
            try:
                api = current_api()
                row = inspect_latest(api, identity, plan['captured_through'])
            except Exception as exc:
                if api is not None:
                    current_api(reset=True)
                row = dict(identity, status='FRESH_SOURCE_UNAVAILABLE', error_type=type(exc).__name__, error=str(exc)[:200])
            fresh.append(row)
    finally:
        close_apis()
    durable_json(output/'fresh-source-tail-checks.json', fresh)
    for profile in profiles:
        print(json.dumps(dict(period=profile['period'], kind=profile['kind'], rows=profile['rows'],
            categories=profile['categories'], changed_fields={field:stats['changed']
                for field,stats in profile['fields'].items()},
            max_price_delta=max((stats['max_abs_delta'] for field,stats in profile['fields'].items()
                                 if field in FIELDS[1:5]), default=0),
            turnover_scale_100_matches={field:dict(source_times_100=stats['source_times_100_equals_live'],
                live_times_100=stats['live_times_100_equals_source'])
                for field,stats in profile['fields'].items() if field in ('amount','volume')}),
            separators=(',', ':')), flush=True)
    result = dict(status=SUCCESS, production_writes=False, plan_sha256=expected,
        candidate_rows=report['missing_rows'], existing_conflicts_kept=report['conflicting_existing_rows'],
        metadata_proposals_by_kind=dict(Counter(row['kind'] for row in proposals)),
        metadata_held=len(held), source_tail_review_identities=len(tails),
        fresh_source_unavailable=sum(row['status']=='FRESH_SOURCE_UNAVAILABLE' for row in fresh),
        fresh_flat_zero_turnover=sum(row.get('encoded_zero_turnover',False) and row.get('flat_ohlc',False) for row in fresh),
        input_detail_sha256={name:sha256_file(directory/name) for name in (
            'comparisons.jsonl.gz','conflicts.jsonl.gz')},
        publication_authorized_by_this_script=False, report_directory=str(output))
    durable_json(output/'evidence-sha256.json', {path.name:sha256_file(path) for path in output.iterdir()
                                                if path.is_file() and path.name!='report.json'})
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--plan-directory', required=True)
    parser.add_argument('--expected-plan-sha256', required=True)
    args = parser.parse_args()
    CONTROL.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='run_', dir=CONTROL))
    report = dict(status='STARTED_NO_WRITES', production_writes=False, report_directory=str(output))
    durable_json(output/'report.json', report)
    try:
        report = run(args.plan_directory, args.expected_plan_sha256, output)
        print(json.dumps(report, separators=(',', ':')), flush=True)
        return 0
    except Exception as exc:
        report.update(status='HIKYUU_TDX_EXTENDED_REVIEW_STOPPED_NO_WRITES', error_type=type(exc).__name__, error=str(exc)[:700])
        print(json.dumps(report, ensure_ascii=False), flush=True)
        return 1
    finally:
        durable_json(output/'report.json', report)


if __name__=='__main__':
    raise SystemExit(main())
