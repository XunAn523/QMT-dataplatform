"""Read-only inventory of non-valid QMT minute bars and their review receipts."""
import argparse
import hashlib
import json
import subprocess

from import_first_minute_day import MinuteDB, PERIODS, source, validated_day
from probe_qmt_920680 import READER
from reviewed_source_quality import PINNED, RECEIPTS


def audit(db, day):
    day = validated_day(day)
    groups = {}
    for period, (table, _) in PERIODS.items():
        relation = source(table, day)
        groups[period] = db.rows(
            "SELECT symbol,quality_status,run_id,count() AS rows,"
            "uniqExact(source_row_hash) AS distinct_row_hashes,"
            "min(bar_time) AS first,max(bar_time) AS last FROM " + relation
            + " AND quality_status!='valid' "
            "GROUP BY symbol,quality_status,run_id "
            "ORDER BY symbol,quality_status,run_id"
        )
    receipts = {}
    for run in sorted({row['run_id'] for rows in groups.values() for row in rows}):
        path = RECEIPTS / (run + '.json')
        if not path.is_file():
            receipts[run] = {'exists': False, 'pinned': run in PINNED}
            continue
        raw = path.read_bytes()
        receipt = json.loads(raw)
        receipts[run] = {
            'exists': True,
            'sha256': hashlib.sha256(raw).hexdigest(),
            'sha256_matches_pin': hashlib.sha256(raw).hexdigest() == PINNED.get(run),
            'status': receipt.get('status'),
            'scope': receipt.get('scope'),
            'audit': receipt.get('audit'),
        }
    return {
        'status': 'READ_ONLY_QUALITY_AUDIT',
        'date': day,
        'nonvalid_groups': groups,
        'nonvalid_rows': {period: sum(int(row['rows']) for row in rows)
                          for period, rows in groups.items()},
        'receipts': receipts,
        'production_writes': False,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--date', default='2024-07-26')
    args = parser.parse_args()
    day = validated_day(args.date)
    auth = json.loads(subprocess.check_output(
        ['sudo', '-n', 'python3', '-c', READER], text=True))
    print(json.dumps(audit(MinuteDB(auth), day), ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
