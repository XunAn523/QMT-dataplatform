"""Record possible leading morning gaps without changing or rejecting source bars."""
from datetime import datetime


def diagnose_opening_gaps(rows):
    days = {}
    for row in rows:
        stamp = str(row['source_index'])
        parsed = datetime.strptime(stamp, '%Y%m%d%H%M%S')
        if parsed.strftime('%Y%m%d%H%M%S') != stamp:
            raise ValueError('Invalid source timestamp')
        day = parsed.strftime('%Y%m%d')
        days.setdefault(day, []).append(parsed)

    cases = []
    for day, values in sorted(days.items()):
        morning = [value for value in values if (9, 30) <= (value.hour, value.minute) <= (11, 30)]
        if not morning:
            cases.append(dict(day=day, status='NO_MORNING_BARS_OBSERVED'))
            continue
        first = min(morning)
        offset = first.hour * 60 + first.minute - (9 * 60 + 30)
        if offset > 0:
            last_missing = first.hour * 60 + first.minute - 1
            cases.append(dict(day=day, status='POSSIBLE_OPENING_GAP',
                first_morning=first.strftime('%H:%M:%S'), candidate_missing_from='09:30',
                candidate_missing_through=f'{last_missing // 60:02d}:{last_missing % 60:02d}',
                candidate_missing_minutes=offset))
    return dict(reference='09:30 as diagnostic reference; source time convention may differ',
                days_with_rows=len(days), affected_days=len(cases), cases=cases,
                policy='Record only; no filling, rejection or inference of actual trading')
