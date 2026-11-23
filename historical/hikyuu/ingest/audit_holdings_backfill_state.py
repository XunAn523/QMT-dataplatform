"""Summarize a Windows backfill checkpoint without changing it or the database."""
import json
from pathlib import Path
import tempfile
from collections import Counter

from historical.hikyuu.ingest.run_terminal_holdings_backfill import RUN_NAME, load_state, save
from historical.hikyuu.ingest.terminal_minute_schedule import digest, task_id

ROOT = Path(__file__).resolve().parents[3]
FINISHED = {'ACK_VERIFIED', 'EMPTY_UNRESOLVED', 'REVIEW_REQUIRED'}


def inspect(run_root):
    wrapper = json.loads((run_root / 'plan.json').read_text(encoding='utf-8'))
    plan = wrapper['data']
    if wrapper.get('sha256') != digest(plan):
        raise ValueError('Frozen plan integrity mismatch')
    symbols, windows = plan['symbols'], plan['windows']
    if (plan.get('schema') != 'terminal-holdings-minute-plan-v1' or len(symbols) != 26
            or len(set(symbols)) != 26 or len(windows) != 51 or plan.get('period') != '1m'
            or plan.get('adjustment') != 'none' or plan.get('fill_data') is not False):
        raise ValueError('Unexpected backfill plan')
    totals, cleanup, by_symbol = Counter(), Counter(), []
    for symbol in symbols:
        counts, cache_counts, unresolved = Counter(), Counter(), []
        for window in windows:
            path = run_root / 'tasks' / (task_id(symbol, window) + '.json')
            if not path.exists():
                status, state = 'NOT_STARTED', {}
            else:
                state = load_state(path)
                if (state.get('code'), state.get('start'), state.get('end')) != (
                        symbol, window['start'], window['end']):
                    raise ValueError('Task identity mismatch: ' + path.name)
                status = state['status']
            counts[status] += 1
            totals[status] += 1
            if status == 'ACK_VERIFIED':
                cache_status = state.get('cache_cleanup', {}).get('status', 'NOT_RECORDED')
                cache_counts[cache_status] += 1
                cleanup[cache_status] += 1
            if status in {'EMPTY_UNRESOLVED', 'REVIEW_REQUIRED'}:
                unresolved.append(dict(start=window['start'], end=window['end'], status=status,
                    reason=state.get('message') or state.get('reason') or state.get('server_notice')))
        by_symbol.append(dict(code=symbol, states=dict(counts), cache=dict(cache_counts), unresolved=unresolved))
    complete = sum(totals[s] for s in FINISHED) == len(symbols) * len(windows)
    return dict(status='HOLDINGS_BACKFILL_STATE_SNAPSHOT', production_writes=False,
        total_windows=len(symbols) * len(windows), all_windows_terminal=complete,
        states=dict(totals), cache_cleanup=dict(cleanup), symbols=by_symbol,
        limitations=['Snapshot is not atomic across tasks; use after the runner stops for final results.',
                     'ACK confirms a source batch, not trading-day or minute completeness.',
                     'Empty source does not prove absence of trading or a prelisting period.',
                     'Database coverage, duplicates and source conflicts require separate checks.'])


def main():
    run_root = ROOT / 'artifacts/historical/hikyuu/terminal_minute_backfill' / RUN_NAME
    result = inspect(run_root)
    root = ROOT / 'artifacts/historical/hikyuu/terminal_backfill_audits'
    root.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='state_', dir=root)) / 'report.json'
    save(output, result)
    print(json.dumps(dict(status=result['status'], production_writes=False,
        total_windows=result['total_windows'], all_windows_terminal=result['all_windows_terminal'],
        states=result['states'], cache_cleanup=result['cache_cleanup'], report=str(output)), ensure_ascii=False))
    for item in result['symbols']:
        print(json.dumps(dict(code=item['code'], states=item['states'], cache=item['cache'],
                              unresolved_windows=len(item['unresolved'])), ensure_ascii=False))


if __name__ == '__main__':
    main()
