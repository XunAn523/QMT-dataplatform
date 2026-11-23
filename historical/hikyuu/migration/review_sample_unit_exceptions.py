"""Summarize existing unit evidence; no database/HDF5 access or writes."""
import collections
import json
from pathlib import Path


def main():
    path = Path('/data/projects/test_home/data-platform/artifacts/historical/hikyuu/migration_20240307/sample_units_x_svea0f/details.json')
    rows = json.loads(path.read_text())
    groups = collections.defaultdict(list)
    for row in rows:
        groups[(row['period'], row['symbol'])].append(row)
    for (period, symbol), items in sorted(groups.items()):
        def counts(values):
            return dict(collections.Counter(values))
        exceptions = []
        for row in items:
            evidence = row['qmt_unit_evidence']
            if evidence.get('strict_matches') != ['100']:
                source = row['qmt']
                exceptions.append(dict(bar_time=row['bar_time'],
                    qmt={k: source[k] for k in ('open', 'high', 'low', 'close', 'amount', 'volume')},
                    qmt_unit_evidence=evidence, mac=row['mac'],
                    mac_unit_evidence=row.get('mac_unit_evidence'),
                    mac_to_qmt_volume_ratio=row.get('mac_to_qmt_volume_ratio')))
        print(json.dumps(dict(period=period, symbol=symbol, rows=len(items),
            qmt_status=counts(r['qmt_unit_evidence']['status'] for r in items),
            qmt_strict=counts(','.join(r['qmt_unit_evidence'].get('strict_matches', [])) or 'NO_MATCH_OR_NON_INFORMATIVE' for r in items),
            qmt_tolerant=counts(','.join(r['qmt_unit_evidence'].get('matches_with_1pct_tolerance', [])) or 'NO_MATCH_OR_NON_INFORMATIVE' for r in items),
            mac_strict=counts(','.join(r.get('mac_unit_evidence', {}).get('strict_matches', [])) or 'NO_MATCH_OR_MISSING_OR_NON_INFORMATIVE' for r in items),
            volume_ratios=counts(str(r.get('mac_to_qmt_volume_ratio')) for r in items),
            exceptions=exceptions), ensure_ascii=False, indent=2))
    print('Read-only report review; no unit rule or candidate data changed.')


if __name__ == '__main__':
    main()
