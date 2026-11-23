"""Read-only audit of old/new BJ daily bars and encoded corporate actions."""
import argparse
import collections
import hashlib
import json
from pathlib import Path
import tempfile

ROOT = Path('/data/projects/test_home/data-platform')
EVIDENCE = ROOT / 'artifacts/historical/hikyuu/migration_20240307'

def compare(left, right):
    shared = sorted(left.keys() & right.keys())
    changed = [date for date in shared if left[date] != right[date]]
    return dict(old_rows=len(left), new_rows=len(right), overlap=len(shared),
                identical=len(shared)-len(changed), conflicting=len(changed),
                old_only=len(left.keys()-right.keys()), new_only=len(right.keys()-left.keys()),
                old_first=min(left, default=None), old_last=max(left, default=None),
                new_first=min(right, default=None), new_last=max(right, default=None),
                conflict_examples=[dict(date=d, old=left[d], new=right[d]) for d in changed[:5]])

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--self-test', action='store_true')
    parser.add_argument('--mapping-report', type=Path, default=EVIDENCE / 'bj_official_mapping_offline_qp7w_c3b')
    args = parser.parse_args()
    if args.self_test:
        r = compare({1:[1], 2:[2], 3:[3]}, {2:[2], 3:[4], 4:[4]})
        assert (r['overlap'],r['identical'],r['conflicting'],r['old_only'],r['new_only']) == (2,1,1,1,1)
        assert compare({}, {})['old_first'] is None
        print('PASS: identical/conflicting/disjoint/empty overlap cases')
        return
    import h5py
    summary = json.loads((args.mapping_report / 'summary.json').read_text())
    checks = json.loads((args.mapping_report / 'candidate-check.json').read_text())
    if summary['confirmed_code_pairs'] != 248 or summary['issues'] or len(checks) != 248:
        raise RuntimeError('Mapping identity audit has not passed')
    pairs = [(r['old_code'], r['official']['new_code']) for r in checks]
    if any(r['status'] != 'CODE_IDENTITY_CONFIRMED_ONLY' for r in checks):
        raise RuntimeError('Unconfirmed mapping')
    if len({x for x,y in pairs}) != 248 or len({y for x,y in pairs}) != 248:
        raise RuntimeError('Mapping is not one-to-one')
    official = json.loads((args.mapping_report / 'official-mapping.json').read_text())
    verified = {(r['old_code'],r['new_code']) for r in official}
    if set(pairs) != verified:
        raise RuntimeError('Candidate pairs differ from saved official mapping')
    src = EVIDENCE / 'mac_base_candidate_94db4q85'
    path = src / 'stkweight-encoded-candidate.jsonl'
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    if digest != '2485cd9915506e1323f1cc1b8d175259ab44b6732610b1471ec3d15a0b80425c':
        raise RuntimeError('Corporate-action candidate hash mismatch')
    weights = collections.defaultdict(dict)
    fields = ('countAsGift','countForSell','priceForSell','bonus',
              'countOfIncreasement','totalCount','freeCount','suogu')
    with path.open() as handle:
        for line in handle:
            row = json.loads(line)
            if row['market'] != 'BJ':
                continue
            bucket = weights[row['code']]
            if row['date'] in bucket:
                raise RuntimeError('Duplicate source corporate-action date')
            bucket[row['date']] = [row[f] for f in fields]
    bars_path = ROOT / 'data/hikyuu/history/prepared/merge_fixed_day/bj_day.h5'
    records = []
    with h5py.File(bars_path, 'r') as f:
        group = f['data']
        def bars(code):
            names = [name for name in ('BJ'+code, 'bj'+code, code) if name in group]
            if not names:
                return {}, None
            if len(names) != 1:
                raise RuntimeError('Ambiguous HDF5 node: '+code)
            ds = group[names[0]]
            if len(ds) > 50000:
                raise RuntimeError('Daily node exceeds bounded read limit: '+code)
            required = ('datetime','openPrice','highPrice','lowPrice','closePrice','transAmount','transCount')
            if not ds.dtype.names or any(k not in ds.dtype.names for k in required):
                raise RuntimeError('Unexpected daily fields')
            result = {}
            for row in ds[:]:
                date = int(row['datetime'])
                if date < 202403070000:
                    continue
                if date in result:
                    raise RuntimeError('Duplicate source daily timestamp: '+code)
                result[date] = [int(row[k]) for k in required[1:]]
            return result, names[0]
        for old,new in pairs:
            left,lnode = bars(old)
            right,rnode = bars(new)
            records.append(dict(old_code=old,new_code=new,old_node=lnode,new_node=rnode,
                                daily=compare(left,right),weights=compare(weights[old],weights[new])))
    out = Path(tempfile.mkdtemp(prefix='bj_overlap_audit_',dir=EVIDENCE))
    (out / 'details.json').write_text(json.dumps(records,ensure_ascii=False,indent=2),encoding='utf-8')
    totals = {}
    for kind in ('daily','weights'):
        totals[kind] = {k:sum(r[kind][k] for r in records) for k in
                        ('old_rows','new_rows','overlap','identical','conflicting','old_only','new_only')}
        totals[kind]['pairs_with_conflicts'] = sum(r[kind]['conflicting']>0 for r in records)
    report = dict(status='AUDIT_ONLY_NO_MERGE',pairs=len(records),totals=totals,
                  daily_cutoff=202403070000,weights_keep_full_history=True,
                  daily_fields=['openPrice','highPrice','lowPrice','closePrice','transAmount','transCount'],
                  weight_fields=fields,source_weights_sha256=digest,
                  daily_missing_nodes=sum(r['old_node'] is None and r['new_node'] is None for r in records),
                  conflict_examples=[r for r in records if r['daily']['conflicting'] or r['weights']['conflicting']][:3],
                  report_directory=str(out),
                  limitations='Compares source encoded values only; not event completeness, date eligibility, QMT priority or production acceptance.')
    (out / 'summary.json').write_text(json.dumps(report,ensure_ascii=False,indent=2),encoding='utf-8')
    print(json.dumps(report,ensure_ascii=False,indent=2))

if __name__ == '__main__':
    main()
