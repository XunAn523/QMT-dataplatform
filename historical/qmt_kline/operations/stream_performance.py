"""Read-only bounded acceptance report. Task numbers are one-based plan positions."""
import argparse
import json
from collections import defaultdict
from pathlib import Path

from ..collection import backfill_flow_state as flow


def summarize(root, first, last, metrics_roots=()):
    root = Path(root)
    plan = flow.load_plan(root/'plan.json')
    if not 1 <= first <= last <= len(plan['tasks']):
        raise ValueError('invalid inclusive task range')
    selected = plan['tasks'][first-1:last]
    counts = dict(tasks=len(selected), collected=0, confirmed=0, cleaned=0)
    starts, ends, collection_times = [], [], []
    groups, group_sizes = {}, defaultdict(int)
    for task in selected:
        name = flow.key(task)+'.json'
        path = root/'tasks'/name
        if not path.exists():
            continue
        record = flow.read(path)
        counts['collected'] += 1
        if flow.confirmed(str(root), plan, task, record):
            counts['confirmed'] += 1
        cleaned = root/'cleanup'/name
        if cleaned.exists() and flow.read(cleaned)['status'] == 'CLEANED':
            counts['cleaned'] += 1
            value = flow.read(cleaned)
            if 'cleaned_epoch' in value:
                ends.append(value['cleaned_epoch'])
        if 'collection_started_epoch' in record:
            starts.append(record['collection_started_epoch'])
            collection_times.append(record['collection_elapsed_seconds'])
        mapping = root/'group_members'/name
        if mapping.exists():
            request = flow.read(mapping)
            groups[request['run_id']] = request
    group_ends = []
    for run_id, request in groups.items():
        group_sizes[str(len(request['descriptor']['members']))] += 1
        marker = root/'group_cleanup'/(run_id+'.json')
        if marker.exists():
            value = flow.read(marker)
            if value['status'] == 'CLEANED' and 'cleaned_epoch' in value:
                group_ends.append(value['cleaned_epoch'])
    complete_timing = (counts['confirmed'] == len(selected) and len(starts) == len(selected) and len(ends) == len(selected)
                       and len(group_ends) == len(groups))
    start = min(starts) if complete_timing else None
    end = max(ends+group_ends) if complete_timing else None
    elapsed = end-start if complete_timing and end > start else None
    stages, cycles = defaultdict(float), defaultdict(int)
    invalid_lines, matched_events = 0, 0
    linux_seconds, linux_attempts = 0.0, 0
    # Local and Linux clocks are never subtracted from each other. Phase records
    # are aggregated only from this Windows acceptance interval and same plan.
    for metrics_root in metrics_roots or (root/'metrics',):
        for path in Path(metrics_root).glob('*.jsonl'):
            with path.open(encoding='utf-8') as stream:
                for line in stream:
                    try:
                        event = json.loads(line)
                    except ValueError:
                        invalid_lines += 1
                        continue
                    if event.get('plan_sha256') != flow.canonical(plan):
                        continue
                    if (event.get('side') == 'linux' and event.get('run_id') in groups and
                            event.get('kind') == 'stage' and event.get('stage') == 'group_import_audit'):
                        linux_seconds += event['elapsed_seconds']
                        linux_attempts += 1
                        continue
                    if event.get('side') != 'windows' or start is None or not start <= event.get('end_epoch', 0) <= end:
                        continue
                    matched_events += 1
                    if event.get('kind') == 'stage':
                        stages[event['stage']] += event['elapsed_seconds']
                    elif event.get('kind') == 'cycle':
                        cycles[event['status']] += 1
    return dict(task_range=[first, last], counts=counts, groups=len(groups), actual_group_sizes=dict(group_sizes),
                timing_status='MEASURED' if elapsed else 'UNAVAILABLE_LEGACY_OR_INCOMPLETE',
                elapsed_seconds=elapsed, tasks_per_minute=60*len(selected)/elapsed if elapsed else None,
                collection_active_seconds=sum(collection_times) if len(collection_times)==len(selected) else None,
                windows_stage_seconds=dict(stages), windows_cycles=dict(cycles),
                matched_metric_events=matched_events, ignored_partial_metric_lines=invalid_lines,
                linux_import_audit_attempts=linux_attempts,
                linux_import_audit_seconds=linux_seconds if linux_attempts else None,
                notes=['No filesystem modification times used.',
                       'Collection and delivery overlap; phase sums must not be added to wall time.',
                       'Legacy stage timings cannot be reconstructed from ACK hashes.',
                       'Linux import timings must be read from its metrics/logs; not inferred from Windows waits.'])


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, required=True)
    parser.add_argument('--first', type=int, required=True)
    parser.add_argument('--last', type=int, required=True)
    parser.add_argument('--metrics-root', type=Path, action='append', default=[])
    args = parser.parse_args(argv)
    print(json.dumps(summarize(args.root, args.first, args.last, args.metrics_root), ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
