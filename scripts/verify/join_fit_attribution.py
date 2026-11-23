"""Offline join of bounded source/worker sidecars; no production network/SDK.

Only same-event, same-boot pairs are accepted. Unmatched sampled events and trace
loss remain explicit. This command never signs a G00 receipt or full population.
"""
import argparse
import hashlib
import json
from pathlib import Path
from scripts.verify.analyze_precise_fit_latency import analyze, InvalidTrace, wall_ns


def key(r):
    return tuple(r[k] for k in ('source_session_id','source_generation','source_sequence','symbol','feed_kind'))


def join(source_rows,worker_rows,*,start_ns,end_ns,replicas):
    sources={};joined=[];missing=0;outside=0;boots=set();seen=set()
    for r in source_rows:
        if r.get('schema')!='source-fit-boundaries.v1':raise InvalidTrace('source_sidecar_schema')
        if not start_ns<=r['callback_wall_ns']<end_ns:continue
        k=key(r)
        if k in sources:raise InvalidTrace('duplicate_source_identity')
        sources[k]=r
        if len(sources)>100000:raise InvalidTrace('source_join_budget')
    for w in worker_rows:
        if w.get('schema')!='worker-fit-boundaries.v1':raise InvalidTrace('worker_sidecar_schema')
        if not (start_ns<=w['callback_wall_ns'] and w['publish_wall_ns']<end_ns):
            outside+=1;continue
        if w['replica'] not in replicas:raise InvalidTrace('unexpected_replica')
        k=key(w);ident=(w['replica'],k)
        if ident in seen:raise InvalidTrace('duplicate_worker_identity')
        seen.add(ident)
        source=sources.get(k)
        if source is None:
            missing+=int(bool(w.get('deterministic_sample')));continue
        if source['boot_id']!=w['boot_id']:raise InvalidTrace('cross_boot_clock')
        if source['clock']!='server_monotonic_ns' or w['clock']!=source['clock']:
            raise InvalidTrace('cross_clock')
        if source['timestamps_ns']['callback_enter']!=w['timestamps_ns']['callback_enter']:
            raise InvalidTrace('callback_identity_timestamp_conflict')
        boots.add(w['boot_id'])
        if len(boots)>1:raise InvalidTrace('mixed_boot_window')
        timestamps={**source['timestamps_ns'],**w['timestamps_ns']}
        joined.append(dict(schema='server-fit-trace.v1',clock=w['clock'],source_boot_id=source['boot_id'],
            worker_boot_id=w['boot_id'],source_pid=source['pid'],worker_pid=w['pid'],
            source_session_id=w['source_session_id'],source_generation=w['source_generation'],
            source_sequence=w['source_sequence'],symbol=w['symbol'],feed_kind=w['feed_kind'],
            callback_wall_ns=w['callback_wall_ns'],publish_wall_ns=w['publish_wall_ns'],
            worker_replica=w['replica'],timestamps_ns=timestamps))
        if len(joined)>100000:raise InvalidTrace('worker_join_budget')
    report=analyze(joined,window_start_ns=start_ns,window_end_ns=end_ns,replicas=replicas)
    report.update(joined_events=len(joined),unmatched_deterministic_worker_events=missing,
                  excluded_worker_events=outside,detailed_trace_completeness='UNVERIFIED',
                  sampled_source_events=len(sources))
    return report


def sealed_rows(directories,role,hashes):
    total=0;files=0
    for directory in directories:
        metadata=json.loads((directory/'run.json').read_text())
        if metadata['role']!=role:raise InvalidTrace('sidecar_role')
        manifest=directory/'manifest.jsonl'
        if not manifest.exists():continue
        if manifest.stat().st_size>64*1024:raise InvalidTrace('manifest_budget')
        for line in manifest.read_text().splitlines():
            m=json.loads(line);name=m['file']
            if not name.startswith('trace-') or Path(name).name!=name:raise InvalidTrace('trace_path')
            path=directory/name;files+=1;total+=path.stat().st_size
            if files>96 or total>3*256*1024**2 or path.stat().st_size>64*1024**2:
                raise InvalidTrace('trace_file_budget')
            digest=hashlib.sha256()
            with path.open('rb') as h:
                while b:=h.read(1024*1024):digest.update(b)
            if digest.hexdigest()!=m['sha256'] or path.stat().st_size!=m['bytes']:
                raise InvalidTrace('trace_hash_or_size')
            hashes[str(path)]=m['sha256']
            with path.open('rb') as h:
                while line:=h.readline(16*1024+1):
                    if len(line)>16*1024:raise InvalidTrace('trace_line_budget')
                    yield json.loads(line)


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--source',type=Path,nargs='+',required=True)
    p.add_argument('--workers',type=Path,nargs='+',required=True)
    p.add_argument('--replicas',nargs='+',required=True)
    p.add_argument('--start',required=True);p.add_argument('--end',required=True)
    p.add_argument('--output',type=Path,required=True);args=p.parse_args(argv)
    if args.output.exists():raise InvalidTrace('output_must_be_new')
    hashes={}
    try:
        report=join(sealed_rows(args.source,'qmt-source',hashes),
            sealed_rows(args.workers,'l2-worker',hashes),start_ns=wall_ns(args.start),
            end_ns=wall_ns(args.end),replicas=args.replicas)
    except (InvalidTrace,KeyError,ValueError,OSError) as exc:
        report=dict(trace_verdict='UNVERIFIED',reason=type(exc).__name__+':'+str(exc),g00_pass_receipt_created=False)
    report['verified_trace_files']=hashes
    with args.output.open('x',encoding='utf-8') as h:json.dump(report,h,indent=2)
    print(json.dumps(dict(output=str(args.output),trace_verdict=report['trace_verdict'])))
    return 0 if report['trace_verdict']=='PASS' else 2


if __name__=='__main__':raise SystemExit(main())
