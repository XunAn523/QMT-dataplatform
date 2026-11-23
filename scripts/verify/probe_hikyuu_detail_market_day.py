"""Read-only full-scope, completed-day TDX detail feasibility study with resume."""
import argparse
from collections import Counter
from contextlib import contextmanager
import datetime as dt
import gzip
import hashlib
import json
import math
import os
from pathlib import Path
import statistics
import sys
import tempfile
import time
from zoneinfo import ZoneInfo

from probe_hikyuu_detail_feasibility import fetch_day, MARKETS

ANOMALIES = {('SH', '501023'), ('SZ', '160105')}


def encoded(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True,
                      allow_nan=False, separators=(',', ':')).encode()


def digest(data):
    return hashlib.sha256(data).hexdigest()


def save(path, value):
    temp = path.with_suffix(path.suffix+'.tmp')
    with temp.open('wb') as stream:
        stream.write(encoded(value))
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temp, path)


def read(path):
    return json.loads(path.read_text(encoding='utf-8'))


def shape(rows):
    """Describe raw values only. No normalization or invented timestamps."""
    prices = [row.get('price') for row in rows]
    volumes = [row.get('vol', row.get('volume')) for row in rows]
    numeric = [x for x in volumes if type(x) in (int, float) and math.isfinite(x)]
    clocks = [row['time'] for row in rows if 'time' in row]
    return dict(rows=len(rows), distinct_prices=len({str(x) for x in prices}),
                missing_price_rows=sum(x is None for x in prices),
                numeric_volume_rows=len(numeric),
                all_zero_volume=bool(rows) and len(numeric)==len(rows) and all(x==0 for x in numeric),
                raw_time_present_rows=len(clocks),
                repeated_time_rows=len(clocks)-len(set(clocks)),
                first_rows=rows[:2], last_rows=rows[-2:])


def day_rows(bars, day):
    return [row for row in bars if int(row['year'])*10000+int(row['month'])*100+int(row['day'])==day]


class Reader:
    def __init__(self, connect, stream):
        self.connect, self.stream, self.api = connect, stream, None
        self.requests = self.retries = 0

    def close(self):
        if self.api is not None:
            try:
                self.api.disconnect()
            except Exception:
                pass
            self.api = None

    def request(self, method, *args):
        for attempt in range(3):
            time.sleep(.1)
            self.requests += 1
            try:
                if self.api is None:
                    self.api = self.connect()
                rows = getattr(self.api, method)(*args)
                if not isinstance(rows, list):
                    raise ConnectionError('Non-list TDX response, not a valid empty result')
                self.stream.write(encoded(dict(method=method,args=args,rows=rows)).decode()+'\n')
                return rows
            except (OSError, ConnectionError, TimeoutError) as exc:
                self.stream.write(encoded(dict(method=method,args=args,error=type(exc).__name__)).decode()+'\n')
                self.close()
                if attempt==2:
                    raise
                self.retries += 1

    def detail(self, method, *args):
        rows = self.request(method, *args)
        if not rows:
            if self.request(method, *args) != []:
                raise ValueError('Empty detail response changed on confirmation')
            sentinel = self.request('get_index_bars', 9, 1, '000001', 0, 1)
            if len(sentinel)!=1:
                raise ConnectionError('Empty detail response without live sentinel')
        return rows


def capture(folder, identity, day, plan_sha, connect):
    folder.mkdir(parents=True, exist_ok=True)
    marker = folder/'receipt.json'
    if marker.exists():
        receipt = read(marker)
        if (receipt['plan_sha256'] != plan_sha or receipt['day'] != day
                or receipt['identity'] != identity['market']+identity['code']
                or receipt['kind'] != identity['kind']):
            raise ValueError('Receipt belongs to another plan')
        for name in ('payload.json.gz', 'requests.jsonl.gz'):
            if digest((folder/name).read_bytes()) != receipt['files'][name]:
                raise ValueError('Saved source file hash changed')
        return receipt, True
    started = time.monotonic()
    market, code = identity['market'], identity['code']
    with tempfile.TemporaryDirectory(dir=folder, prefix='attempt_') as directory:
        work = Path(directory)
        with gzip.open(work/'requests.jsonl.gz', 'wt', encoding='utf-8') as log:
            reader = Reader(connect, log)
            try:
                method = 'get_index_bars' if identity['kind']=='INDEX' else 'get_security_bars'
                daily = day_rows(reader.request(method, 9, MARKETS[market], code, 0, 800), day)
                data, summary = {}, {}
                for dataset in ('TIMELINE', 'TRANSACTION'):
                    before = time.monotonic()
                    rows, info = fetch_day(reader.detail, dataset, MARKETS[market], code, day)
                    # Re-read the first page to detect source changes during pagination.
                    if dataset=='TIMELINE':
                        head = reader.detail('get_history_minute_time_data', MARKETS[market], code, day)
                        stable = head == rows
                    else:
                        head = reader.detail('get_history_transaction_data', MARKETS[market], code, 0, 2000, day)
                        stable = head == rows[:len(head)] and (bool(head)==bool(rows))
                    if not stable:
                        raise ValueError('Source first page changed during capture')
                    data[dataset] = rows
                    flags = []
                    description = shape(rows)
                    if not rows:
                        flags.append('EMPTY_CONFIRMED_NOT_CLASSIFIED')
                    if description['all_zero_volume']:
                        flags.append('ALL_ZERO_VOLUME_REVIEW')
                    if len(daily)!=1:
                        flags.append('DAY_REFERENCE_MISSING_OR_MULTIPLE_REVIEW')
                    else:
                        volume = daily[0].get('vol')
                        if (type(volume) in (int,float) and volume>0
                                and (not rows or description['all_zero_volume'])):
                            flags.append('POSITIVE_DAY_VOLUME_WITH_EMPTY_OR_ZERO_DETAIL_REVIEW')
                    if dataset=='TRANSACTION' and len(rows)==1:
                        flags.append('SINGLE_RECORD_REVIEW')
                    if info['status'] in ('CAP_EXCEEDED', 'ROW_COUNT_REVIEW'):
                        flags.append(info['status'])
                    summary[dataset] = dict(info, shape=description, flags=flags,
                        seconds=round(time.monotonic()-before,3),
                        gzip_json_bytes=len(gzip.compress(encoded(rows),mtime=0)))
                final_daily = day_rows(reader.request(method, 9, MARKETS[market], code, 0, 800), day)
                if daily != final_daily:
                    raise ValueError('TDX DAY reference changed during capture')
                data['DAY_reference'] = daily
                receipt = dict(identity=market+code,kind=identity['kind'],day=day,
                               plan_sha256=plan_sha, datasets=summary, day_reference=daily,
                               day_reference_status='ONE_BAR' if len(daily)==1 else 'MISSING_OR_MULTIPLE_REVIEW',
                               requests=reader.requests,retries=reader.retries,
                               seconds=round(time.monotonic()-started,3))
            finally:
                reader.close()
        (work/'payload.json.gz').write_bytes(gzip.compress(encoded(data),mtime=0))
        receipt['files'] = {}
        for name in ('payload.json.gz','requests.jsonl.gz'):
            receipt['files'][name] = digest((work/name).read_bytes())
            os.replace(work/name,folder/name)
        save(marker, receipt)
        return receipt, False


def summarize(receipts, main_day):
    groups = []
    for kind in ('EQUITY','INDEX','FUND'):
        selected = [r for r in receipts if r['kind']==kind and r['day']==main_day]
        for dataset in ('TIMELINE','TRANSACTION'):
            values = [r['datasets'][dataset] for r in selected]
            times = sorted(v['seconds'] for v in values)
            groups.append(dict(kind=kind,dataset=dataset,securities=len(values),
                statuses=dict(Counter(v['status'] for v in values)),
                flags=dict(Counter(flag for v in values for flag in v['flags'])),
                max_rows=max((v['shape']['rows'] for v in values),default=0),
                max_pages=max((v['pages'] for v in values),default=0),
                total_seconds=round(sum(times),2),
                mean_seconds=round(statistics.mean(times),4) if times else None,
                p95_seconds=times[max(0,math.ceil(len(times)*.95)-1)] if times else None,
                gzip_json_bytes=sum(v['gzip_json_bytes'] for v in values)))
    return groups


@contextmanager
def lock(path):
    import fcntl
    with path.open('a') as stream:
        fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--day',required=True,type=dt.date.fromisoformat)
    parser.add_argument('--resume',type=Path)
    args = parser.parse_args()
    today = dt.datetime.now(ZoneInfo('Asia/Shanghai')).date()
    if not 0 < (today-args.day).days <= 30:
        parser.error('Use a completed date in the preceding 30 calendar days')
    sys.path.insert(0,str(Path(__file__).resolve().parents[2]/'historical/hikyuu/migration'))
    from hikyuu_daily_incremental import connect_tdx
    from hikyuu_clickhouse_auth import load_auth
    from import_first_minute_day import MinuteDB
    from hikyuu_fund_release import load_fund_release
    from hikyuu_kline_coverage_preflight import identity_scope
    from test_qmt_isolated import BASE
    root = BASE/'detail_market_day_20261026'
    root.mkdir(parents=True,exist_ok=True)
    output = args.resume.resolve() if args.resume else Path(tempfile.mkdtemp(prefix='run_',dir=root))
    if output.parent.resolve()!=root.resolve() or not output.is_dir():
        parser.error('Resume must be an existing run directory in '+str(root))
    print(json.dumps(dict(phase='STARTING_READ_ONLY_PROBE',report_directory=str(output))),flush=True)
    with lock(output/'probe.lock'):
        day = int(args.day.strftime('%Y%m%d'))
        source_hashes = {p.name:digest(p.read_bytes()) for p in (Path(__file__),
                        Path(__file__).with_name('probe_hikyuu_detail_feasibility.py'))}
        if (output/'plan.json').exists():
            plan = read(output/'plan.json')
            if plan['day']!=day or plan['source_hashes']!=source_hashes:
                raise ValueError('Resume date or probe code differs from saved plan')
        else:
            db = MinuteDB(load_auth())
            scope = identity_scope(db,load_fund_release(required=True))
            selected = [r for r in scope if r['kind']!='EQUITY' or int(r['valid'])==1]
            tables = db.rows("SELECT table,name,type FROM system.columns WHERE database='hku_data' "
                             "AND table IN ('timeline','transdata') ORDER BY table,position")
            plan = dict(day=day,scope=selected,excluded_inactive_equities=len(scope)-len(selected),
                        source_hashes=source_hashes,formal_columns=tables)
            save(output/'plan.json',plan)
        plan_sha = digest(encoded(plan))
        jobs = [(r,day) for r in plan['scope']]
        for row in plan['scope']:
            if (row['market'],row['code']) in ANOMALIES:
                for offset in range(1,7):
                    date = args.day-dt.timedelta(days=offset)
                    if date.weekday()<5:
                        jobs.append((row,int(date.strftime('%Y%m%d'))))
        receipts, errors = [], []
        reused = 0
        started = last_progress = time.monotonic()
        for i,(identity,job_day) in enumerate(jobs,1):
            folder = output/(identity['market']+identity['code'])/str(job_day)
            try:
                receipt, was_reused = capture(folder,identity,job_day,plan_sha,connect_tdx)
                receipts.append(receipt)
                reused += was_reused
            except Exception as exc:
                error = dict(identity=identity['market']+identity['code'],day=job_day,
                             error_type=type(exc).__name__,error=str(exc)[:500])
                errors.append(error)
                with (output/'errors.jsonl').open('a',encoding='utf-8') as stream:
                    stream.write(encoded(error).decode()+'\n')
            if i%100==0 or time.monotonic()-last_progress>=30:
                print(json.dumps(dict(completed=i,total=len(jobs),errors=len(errors),reused=reused)),flush=True)
                last_progress=time.monotonic()
            if len(errors)>=20:
                break  # Avoid hammering an unavailable source across thousands of securities.
        groups = summarize(receipts,day)
        for group in groups:
            print(json.dumps(group),flush=True)
        anomalies = [r for r in receipts if (r['identity'][:2],r['identity'][2:]) in ANOMALIES]
        save(output/'fund-anomalies.json',anomalies)
        for item in anomalies:
            print(json.dumps(dict(fund_detail=dict(identity=item['identity'],day=item['day'],
                day_reference=item['day_reference'],datasets={name:dict(status=value['status'],
                flags=value['flags'],rows=value['shape']['rows'],
                all_zero_volume=value['shape']['all_zero_volume'],
                distinct_prices=value['shape']['distinct_prices'],
                first_raw=value['shape']['first_rows'][:1])
                for name,value in item['datasets'].items()})),ensure_ascii=False),flush=True)
        report = dict(status='TDX_DETAIL_MARKET_DAY_STUDIED_NO_WRITES' if not errors else
                      'TDX_DETAIL_MARKET_DAY_INCOMPLETE_NO_WRITES',production_writes=False,
                      day=day,scope_by_kind=dict(Counter(r['kind'] for r in plan['scope'])),
                      planned_jobs=len(jobs),completed_jobs=len(receipts),reused_jobs=reused,
                      errors=errors,groups=groups,elapsed_seconds=round(time.monotonic()-started,2),
                      request_count=sum(r['requests'] for r in receipts),
                      report_directory=str(output),plan_sha256=plan_sha,
                      limitations='Confirmed empty is not absence of trades. DAY reference is TDX, not independent truth. '
                      'No L2 completeness, continuous history, database import or 15:30 readiness certification. '
                      'On resume request_count includes cached jobs; elapsed_seconds describes this invocation only.')
        save(output/'report.json',report)
        print(json.dumps(report,ensure_ascii=False),flush=True)


if __name__=='__main__':
    main()
