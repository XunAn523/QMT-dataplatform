"""Read-only health evidence for the opt-in replacement roles.

Functional readiness and measured latency are separate. This report never
unlocks G00/G01 or substitutes for the staged real-market acceptance.
"""
import argparse
import json
from pathlib import Path
import re
import time


def deployed_evidence(root, approved, previous=None, *, state_reader=None, now_ns=None, phase='UNKNOWN'):
    """Track the three split roles separately from retained legacy workers."""
    from scripts.verify.acceptance_snapshot import process_state
    def actual_release(state):
        paths=set(re.findall(r'/opt/data-platform/releases/([0-9a-f]{40})(?=/|:|$)',state.get('pythonpath') or ''))
        declared=state.get('release')
        if re.fullmatch('[0-9a-f]{40}',declared or ''):
            return declared if not paths or paths=={declared} else None
        return next(iter(paths)) if len(paths)==1 else None
    now_ns = time.time_ns() if now_ns is None else now_ns
    lanes = ('l1', 'l2') if set(approved) == {
        f'data-platform-realtime-split@{lane}.service' for lane in ('l1', 'l2')} else ('l1', 'l2', 'gateway')
    expected = {f'data-platform-realtime-split@{lane}.service' for lane in lanes}
    if set(approved) != expected or any(not re.fullmatch('[0-9a-f]{40}', x) for x in approved.values()):
        raise ValueError('exact split component release map required')
    reader = state_reader or process_state
    states, samples, checks = {}, {}, {}
    for lane in lanes:
        unit=f'data-platform-realtime-split@{lane}.service'
        states[unit]=reader(unit)
        checks[lane+'_active_release']=states[unit]['ActiveState']=='active' and int(states[unit]['MainPID'])>0 and actual_release(states[unit])==approved[unit]
        path=Path(root)/('status-'+lane+'.json')
        if path.is_symlink() or path.stat().st_size>65536:raise ValueError('split status bound')
        sample=json.loads(path.read_bytes());samples[lane]=sample
        checks[lane+'_status_identity']=sample.get('pid')==int(states[unit]['MainPID']) and sample.get('release')==approved[unit]
        checks[lane+'_status_fresh']=0<=now_ns-sample['sampled_at_utc_ns']<=5_000_000_000
        checks[lane+'_evidence']=not sample.get('evidence_failed',False) and sample.get('persistence_healthy',True)
        if lane == 'l1' and 'bar_worker' in sample:
            checks['l1_receive_bar_pipeline'] = (sample.get('ready') is True and sample.get('bar_worker_live') is True
                and sample.get('bar_epoch_current') is True
                and not sample['bar_worker'].get('failed', True)
                and not sample.get('bar_input', {}).get('rejected_total', 0)
                and not sample.get('bar_output', {}).get('rejected_total', 0)
                and not sample.get('stats', {}).get('source_rejected_total', 0))
            if phase in {'POSTCLOSE','NONTRADING','PREOPEN'}:
                checks['l1_receive_bar_pipeline']=(sample.get('bar_worker_live') is True
                    and not sample['bar_worker'].get('failed',True)
                    and not sample.get('bar_input',{}).get('rejected_total',0)
                    and not sample.get('bar_output',{}).get('rejected_total',0))
    changed=[]
    if previous:
        for unit,state in states.items():
            old=previous.get('states',{}).get(unit,{})
            if any(old.get(k)!=state.get(k) for k in ('MainPID','NRestarts','ExecMainStartTimestampMonotonic','unit_sha256')):changed.append(unit)
    stats=samples['l2'].get('stats',{})
    latency='UNVERIFIED' if not stats.get('fitted') or stats.get('callback_missing') else ('FAIL' if stats.get('callback_ge_1ms',0) else 'PASS')
    from realtime.split_runtime.monitor_contracts import current_latency,current_gateway_latency
    latency_window=current_latency(samples['l2'],(previous or {}).get('samples',{}).get('l2'),phase=phase)
    latency_window['ws_send']=current_gateway_latency(samples.get('gateway', {}),(previous or {}).get('samples',{}).get('gateway'),phase=phase)
    if phase!='UNKNOWN':latency=latency_window['callback']['status']
    checks['l2_quality_provenance_bounded']=not stats.get('quality_reason_overflow',0)
    if 'input_population' in samples['l2']:
        population=samples['l2']['input_population']
        checks['l2_input_accounting']=(population.get('consistent') is True
            and population.get('complete_timing') is True and population.get('input_total')==stats.get('input')
            and not population.get('outcomes',{}).get('error') and not stats.get('tail_export_rejected',0))
        checks['l2_record_maxima_evidence']=not population.get('record_maxima_omitted',0)
    return dict(states=states,samples=samples,checks=checks,changed_units=changed,
        baseline_available=bool(previous),phase=phase,current_latency=latency_window,
        latency_every_event_lt_1ms=latency,market_correctness='UNVERIFIED')


def evaluate(root, expected_commit, *, now_ns):
    if not re.fullmatch(r'[0-9a-f]{40}', expected_commit):
        raise ValueError('fixed full release required')
    checks, samples = {}, {}
    for lane in ('l1', 'l2', 'gateway'):
        try:
            path = Path(root) / ('status-' + lane + '.json')
            if path.is_symlink() or path.stat().st_size > 65536:
                raise ValueError('invalid status file')
            value = json.loads(path.read_text())
            sampled = value['sampled_at_utc_ns']
            checks[lane + '_fresh_status'] = type(sampled) is int and 0 <= now_ns - sampled <= 5_000_000_000
            checks[lane + '_release'] = value['release'] == expected_commit
            checks[lane + '_ready'] = value.get('ready', lane == 'gateway') is True
            checks[lane + '_evidence_saved'] = value.get('evidence_failed', False) is False
            checks[lane + '_persistence'] = value.get('persistence_healthy', True) is True
            samples[lane] = value
        except (OSError, ValueError, KeyError, TypeError):
            checks[lane + '_fresh_status'] = False
            checks[lane + '_release'] = False
            checks[lane + '_ready'] = False
    stats = samples.get('l2', {}).get('stats', {})
    measured = stats.get('fitted', 0)
    latency = 'UNVERIFIED' if not measured or stats.get('callback_missing', 0) else (
        'PASS' if stats.get('callback_ge_1ms', 0) == 0 else 'FAIL')
    return dict(passed=all(checks.values()), checks=checks, samples=samples,
        latency_every_event_lt_1ms=latency, market_correctness='UNVERIFIED', acceptance_ready=False)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', required=True)
    parser.add_argument('--expected-commit', required=True)
    args = parser.parse_args(argv)
    result = evaluate(args.root, args.expected_commit, now_ns=time.time_ns())
    print(json.dumps(result, ensure_ascii=False))
    return 0 if result['passed'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
