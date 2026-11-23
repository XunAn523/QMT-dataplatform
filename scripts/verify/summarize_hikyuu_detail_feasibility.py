"""Offline verification and summary of a TDX detail probe; no network or DB."""
import argparse
from collections import Counter
import datetime as dt
import gzip
import hashlib
import json
from pathlib import Path
import statistics


def load_verified(root):
    report = json.loads((root / 'report.json').read_text(encoding='utf-8'))
    rows = [json.loads(line) for line in (root / 'details.jsonl').read_text(encoding='utf-8').splitlines()]
    if report['status'] != 'TDX_DETAIL_FEASIBILITY_SAMPLED_NO_WRITES':
        raise ValueError('Unexpected capture status')
    keys = [(r['kind'], r['market'], r['code'], r['day'], r['dataset']) for r in rows]
    if len(keys) != len(set(keys)):
        raise ValueError('Duplicate sample key')
    identities = {key[:3] for key in keys}
    expected = {(*identity, day, dataset) for identity in identities
                for day in report['dates'] for dataset in ('TIMELINE', 'TRANSACTION')}
    if set(keys) != expected or len(identities) != report['sample_identities']:
        raise ValueError('Incomplete sample grid')
    for row in rows:
        if row['status'] == 'ERROR':
            continue
        filename = f"{row['market']}{row['code']}-{row['day']}-{row['dataset']}.json.gz"
        if row['payload_file'] != filename or Path(filename).name != filename:
            raise ValueError('Unexpected payload path')
        packed = (root / filename).read_bytes()
        if hashlib.sha256(packed).hexdigest() != row['sha256'] or len(packed) != row['gzip_bytes']:
            raise ValueError('Payload hash or size mismatch')
        raw = gzip.decompress(packed)
        values = json.loads(raw)
        if not isinstance(values, list) or len(values) != row['rows'] or len(raw) != row['json_bytes']:
            raise ValueError('Payload row count or JSON size mismatch')
        if row['dataset'] == 'TIMELINE':
            status = 'EMPTY' if not values else 'EXPECTED_240' if len(values)==240 else 'ROW_COUNT_REVIEW'
            if status != row['status']:
                raise ValueError('Timeline status contradicts payload')
    for name, totals in report['datasets'].items():
        subset = [r for r in rows if r['dataset']==name]
        for key in ('rows', 'gzip_bytes'):
            if sum(r.get(key, 0) for r in subset) != totals[key]:
                raise ValueError('Report totals differ: '+key)
    return report, rows


def metrics(rows):
    nonempty = [r for r in rows if r.get('rows', 0)>0 and r['status']!='ERROR']
    return dict(samples=len(rows), statuses=dict(Counter(r['status'] for r in rows)),
                nonempty=len(nonempty),
                max_rows=max((r['rows'] for r in nonempty), default=0),
                max_pages=max((r['pages'] for r in nonempty), default=0),
                nonempty_mean_seconds=round(statistics.mean(r['seconds'] for r in nonempty), 4) if nonempty else None,
                nonempty_mean_gzip_bytes=round(statistics.mean(r['gzip_bytes'] for r in nonempty), 1) if nonempty else None)


def summarize(report, rows):
    through = dt.date.fromisoformat(report['through'])
    recent_start = int((through-dt.timedelta(days=6)).strftime('%Y%m%d'))
    identities = []
    for kind, market, code in sorted({(r['kind'],r['market'],r['code']) for r in rows}):
        item = dict(kind=kind, identity=market+code)
        for dataset in ('TIMELINE', 'TRANSACTION'):
            subset = [r for r in rows if (r['kind'],r['market'],r['code'],r['dataset'])==(kind,market,code,dataset)]
            item[dataset] = dict(nonempty_dates=[r['day'] for r in subset if r.get('rows',0)>0],
                                 empty_dates=[r['day'] for r in subset if r['status']=='EMPTY'],
                                 errors=[r['day'] for r in subset if r['status']=='ERROR'],
                                 recent=metrics([r for r in subset if r['day']>=recent_start]))
        identities.append(item)
    groups = []
    for kind in sorted({r['kind'] for r in rows}):
        for dataset in ('TIMELINE', 'TRANSACTION'):
            for era in ('HISTORICAL_ANCHORS', 'RECENT_WEEK'):
                subset = [r for r in rows if r['kind']==kind and r['dataset']==dataset
                          and (r['day']>=recent_start)==(era=='RECENT_WEEK')]
                groups.append(dict(kind=kind,dataset=dataset,era=era,**metrics(subset)))
    return dict(status='TDX_DETAIL_OFFLINE_SUMMARY_VERIFIED_NO_DB_WRITES', production_writes=False,
                through=report['through'], identities=identities, groups=groups,
                limitations='Nonempty cost excludes empty probes. Sample is not population-weighted; '
                'no exact historical depth, continuous coverage, current-day readiness or total completion ETA proven.')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source-directory', required=True, type=Path)
    args = parser.parse_args()
    report, rows = load_verified(args.source_directory)
    result = summarize(report, rows)
    for item in result['identities']:
        print(json.dumps(item, ensure_ascii=False), flush=True)
    for item in result['groups']:
        print(json.dumps(item, ensure_ascii=False), flush=True)
    result['source_report_sha256'] = hashlib.sha256((args.source_directory/'report.json').read_bytes()).hexdigest()
    result['source_details_sha256'] = hashlib.sha256((args.source_directory/'details.jsonl').read_bytes()).hexdigest()
    path = args.source_directory/'offline-summary.json'
    path.write_text(json.dumps(result,ensure_ascii=False,indent=2),encoding='utf-8')
    print(json.dumps(dict(status=result['status'],production_writes=False,report_path=str(path))), flush=True)


if __name__ == '__main__':
    main()
