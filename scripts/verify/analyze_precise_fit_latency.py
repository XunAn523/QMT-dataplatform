"""Offline exact per-event latency accounting; never connects to production.

Input is a server-generated trace, NOT WS client receive timestamps. The current
production release does not emit this trace. Missing boundaries must remain
UNVERIFIED; lifetime histogram quantiles cannot be converted into exact traces.
No production adapter or source instrumentation is installed by this command.
"""
from __future__ import annotations

import argparse
from collections import Counter
from datetime import datetime
import hashlib
import json
from pathlib import Path

POINTS = (
    'callback_enter', 'source_enqueue_boundary', 'source_dequeue',
    'source_send_begin', 'worker_decode_begin', 'worker_decode_end',
    'normalize_end', 'fit_end', 'publish_end',
)
STAGES = (
    'callback_to_enqueue', 'source_queue_wait', 'source_prepare_encode',
    'source_send_to_worker_decode', 'worker_decode', 'normalize', 'fit', 'publish',
)
LIMIT_NS = 1_000_000
MAX_INPUT = 64 * 1024**2
MAX_LINE = 16 * 1024
MAX_RECORDS = 100_000


class InvalidTrace(ValueError):
    pass


def positive_integer(value):
    return type(value) is int and value > 0


def summarize(values):
    ordered=sorted(values); n=len(ordered)
    def q(percent):
        return ordered[(n*percent+99)//100-1] if n else None
    return dict(samples=n, p50_ns=q(50), p95_ns=q(95), p99_ns=q(99),
                max_ns=ordered[-1] if n else None,
                ge_1ms=sum(v>=LIMIT_NS for v in values))


def analyze(rows, *, window_start_ns, window_end_ns, replicas, minimum_samples=100):
    if (not positive_integer(window_start_ns) or not positive_integer(window_end_ns)
            or window_start_ns>=window_end_ns or not replicas
            or len(replicas)!=len(set(replicas)) or not positive_integer(minimum_samples)):
        raise InvalidTrace('analysis_scope')
    values={r:{s:[] for s in (*STAGES,'callback_to_publish')} for r in replicas}
    generations={}; seen=set(); excluded=0; count=0; slow=[]; contributors=Counter()
    for row in rows:
        count+=1
        if count>MAX_RECORDS:raise InvalidTrace('record_budget')
        if row.get('schema')!='server-fit-trace.v1' or row.get('clock')!='server_monotonic_ns':
            raise InvalidTrace('server_trace_schema_required')
        if not row.get('source_boot_id') or row['source_boot_id']!=row.get('worker_boot_id'):
            raise InvalidTrace('cross_boot_clock')
        replica=row.get('worker_replica')
        if replica not in values:raise InvalidTrace('unexpected_replica')
        for key in ('source_pid','worker_pid','source_sequence','callback_wall_ns','publish_wall_ns'):
            if not positive_integer(row.get(key)):raise InvalidTrace('invalid_'+key)
        for key in ('symbol','feed_kind','source_session_id','source_generation'):
            if not isinstance(row.get(key),(str,int)) or isinstance(row.get(key),bool) or str(row[key])=='':
                raise InvalidTrace('missing_event_identity')
        if row['publish_wall_ns']<row['callback_wall_ns']:
            raise InvalidTrace('wall_clock_regression')
        if not (window_start_ns<=row['callback_wall_ns']
                and row['publish_wall_ns']<window_end_ns):
            excluded+=1;continue
        generation=(row['source_boot_id'],row['source_pid'],row['worker_pid'],
                    row['source_session_id'],row['source_generation'])
        if replica in generations and generations[replica]!=generation:
            raise InvalidTrace('process_or_source_generation_changed')
        generations[replica]=generation
        identity=(replica,row['source_session_id'],row['source_generation'],row['source_sequence'])
        if identity in seen:raise InvalidTrace('duplicate_event_identity')
        seen.add(identity)
        times=row.get('timestamps_ns',{})
        if not isinstance(times,dict) or set(times)!=set(POINTS) or any(not positive_integer(times[k]) for k in POINTS):
            raise InvalidTrace('missing_or_inexact_timestamp')
        stamps=[times[k] for k in POINTS]
        if any(b<a for a,b in zip(stamps,stamps[1:])):raise InvalidTrace('non_monotonic_boundaries')
        stages={s:b-a for s,a,b in zip(STAGES,stamps,stamps[1:])}
        elapsed=stamps[-1]-stamps[0]
        assert sum(stages.values())==elapsed
        for stage,ns in stages.items():values[replica][stage].append(ns)
        values[replica]['callback_to_publish'].append(elapsed)
        if elapsed>=LIMIT_NS:
            largest=max(stages,key=stages.get);contributors[largest]+=1
            if len(slow)<128:
                slow.append(dict(replica=replica,symbol=row['symbol'],feed_kind=row['feed_kind'],
                                 source_sequence=row['source_sequence'],elapsed_ns=elapsed,
                                 stages_ns=stages,largest_stage=largest))
    result={r:{s:summarize(v) for s,v in d.items()} for r,d in values.items()}
    violations=sum(d['callback_to_publish']['ge_1ms'] for d in result.values())
    insufficient=any(d['callback_to_publish']['samples']<minimum_samples for d in result.values())
    verdict='FAIL' if violations else 'UNVERIFIED' if insufficient else 'PASS'
    return dict(schema='precise-fit-analysis.v1',trace_verdict=verdict,
                scope='provided_server_trace_only',comparison='callback_to_publish_ns < 1000000',
                full_population_verdict='UNVERIFIED',g00_pass_receipt_created=False,
                window_start_ns=window_start_ns,window_end_ns=window_end_ns,
                excluded_outside_window=excluded,per_replica=result,
                slow_event_examples=slow,slow_event_examples_retention='first_128_not_all_slow_events',
                largest_stage_for_slow_events=dict(contributors),
                attribution_limit='Largest measured stage is not proof of OS/GIL/network root cause; '
                                  'source_send_to_worker_decode includes send, transport, scheduling and envelope decode; '
                                  'per-stage quantiles are not additive; full population needs independent completeness counters.')


def read_rows(path, *, digest=None):
    if path.stat().st_size>MAX_INPUT:raise InvalidTrace('input_byte_budget')
    total=0
    with path.open('rb') as handle:
        while line:=handle.readline(MAX_LINE+1):
            total+=len(line)
            if total>MAX_INPUT:raise InvalidTrace('input_byte_budget')
            if len(line)>MAX_LINE:raise InvalidTrace('line_budget')
            if digest is not None:digest.update(line)
            try:row=json.loads(line)
            except (ValueError,UnicodeDecodeError) as exc:raise InvalidTrace('invalid_json_line') from exc
            if not isinstance(row,dict):raise InvalidTrace('invalid_record')
            yield row


def wall_ns(text):
    dt=datetime.fromisoformat(text)
    if dt.utcoffset() is None:raise InvalidTrace('window_timezone_required')
    # Freeze whole-second window boundaries; no float rounding of event stamps.
    if dt.microsecond:raise InvalidTrace('whole_second_window_required')
    epoch=datetime.fromisoformat('1970-01-01T00:00:00+00:00')
    delta=dt-epoch
    return (delta.days*86400+delta.seconds)*1_000_000_000


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--input',type=Path,required=True);p.add_argument('--output',type=Path,required=True)
    p.add_argument('--start',required=True);p.add_argument('--end',required=True)
    p.add_argument('--replicas',nargs='+',required=True)
    args=p.parse_args(argv)
    if args.input.resolve()==args.output.resolve() or args.output.exists():raise InvalidTrace('output_must_be_new')
    try:
        digest=hashlib.sha256()
        report=analyze(read_rows(args.input,digest=digest),window_start_ns=wall_ns(args.start),
                       window_end_ns=wall_ns(args.end),replicas=args.replicas)
        report['input_sha256']=digest.hexdigest()
    except InvalidTrace as exc:
        report=dict(schema='precise-fit-analysis.v1',trace_verdict='UNVERIFIED',
                    reason=str(exc),g00_pass_receipt_created=False)
    with args.output.open('x',encoding='utf-8') as handle:json.dump(report,handle,ensure_ascii=False,indent=2)
    print(json.dumps(dict(trace_verdict=report['trace_verdict'],output=str(args.output))))
    return 0 if report['trace_verdict']=='PASS' else 2


if __name__=='__main__':raise SystemExit(main())
