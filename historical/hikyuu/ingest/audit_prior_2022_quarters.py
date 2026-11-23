"""Summarize prior 2022 task records without interpreting empty source as suspension."""
from collections import Counter
from pathlib import Path

from historical.hikyuu.ingest.market_minute_contract import expected_quarters
from historical.hikyuu.ingest.run_terminal_holdings_backfill import load_state
from historical.hikyuu.ingest.terminal_minute_schedule import task_id


def audit(root, batches, *, progress=lambda count:None):
    root = Path(root)
    windows = [item for item in expected_quarters() if item['start'].startswith('2022')]
    if len(windows) != 4: raise ValueError('Unexpected previous 2022 scope')
    counts, examples, affected = Counter(), {}, set()
    symbols = [code for batch in batches for code in batch]
    if len(symbols) != len(set(symbols)): raise ValueError('Duplicate prior securities')
    final = {'ACK_VERIFIED','EMPTY_UNRESOLVED','REVIEW_REQUIRED','PRE_LISTING_EXCLUDED'}
    for code in symbols:
        for window in windows:
            path = root / 'tasks' / (task_id(code, window) + '.json')
            if not path.exists():
                status = 'MISSING_TASK_RECORD'
            else:
                try:
                    if path.is_symlink() or not path.is_file() or path.stat().st_size > 1024 * 1024:
                        raise ValueError('Invalid prior task')
                    state = load_state(path)
                    if (state.get('code'),state.get('start'),state.get('end')) != (code,window['start'],window['end']):
                        raise ValueError('Prior task identity differs')
                    status = state.get('status') if state.get('status') in final else 'INCOMPLETE_TASK_RECORD'
                except (OSError, ValueError, TypeError, KeyError):
                    status = 'INVALID_TASK_RECORD'
            counts[status] += 1
            if status in ('EMPTY_UNRESOLVED','REVIEW_REQUIRED','MISSING_TASK_RECORD','INCOMPLETE_TASK_RECORD','INVALID_TASK_RECORD'):
                affected.add(code)
                examples.setdefault(status, [])
                if len(examples[status]) < 5: examples[status].append(dict(code=code, **window))
            done = sum(counts.values())
            if done % 5000 == 0: progress(done)
    return dict(status='PRIOR_2022_TASK_RECORDS_SUMMARIZED',start='20220101',end='20221231',
                securities=len(symbols),total_tasks=len(symbols)*4,task_counts=dict(sorted(counts.items())),
                securities_with_unresolved_records=len(affected),examples=examples,
                coverage_verified=False,production_writes=False)
