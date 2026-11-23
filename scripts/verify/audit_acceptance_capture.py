"""Read-only, bounded audit of tester wire/index packages; never connects to production.

Mixed runs invalidate an aggregate report even when every frame hash matches.
Per-run observations are diagnostics, not a reconstruction of lost coverage or a
market acceptance PASS. Normalized L2 identities model the already deployed fix.
"""
from __future__ import annotations

import argparse
from collections import Counter
from contextlib import ExitStack
import hashlib
import json
from pathlib import Path
import re

MAX_FRAME = 2 * 1024**2
MAX_ROWS = 100_000
MAX_BYTES = 128 * 1024**2
MAX_RUNS = 32


class EvidenceError(ValueError):
    pass


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()


def fingerprint(value):
    return hashlib.sha256(canonical(value)).hexdigest()


def bounded_json(line):
    def reject(_): raise EvidenceError('non_finite_json')
    return json.loads(line, parse_constant=reject)


def safe_shard(root, name):
    if not isinstance(name, str) or not re.fullmatch(r'wire_[A-Za-z0-9_-]+\.bin', name):
        raise EvidenceError('invalid_shard_name')
    path = root/name
    if path.is_symlink() or not path.is_file() or path.resolve().parent != root.resolve():
        raise EvidenceError('shard_outside_capture')
    return path


def new_run():
    return dict(frames=0, wire_bytes=0, routes=Counter(), events=Counter(),
                first_recv_at=None, last_recv_at=None, l2_quality=Counter(),
                l2_groups={}, l2_normalized=set(), l2_identity_missing=0,
                bar_final_count=0, final_delay_ns=[], final_after_due_ns=[],
                bar_lineage_present=0, bar_business_count=0)


def observe(run, row, wire):
    run['frames'] += 1; run['wire_bytes'] += len(wire)
    run['routes'][row['route']] += 1
    stamp=row.get('recv_at')
    if not isinstance(stamp,str): raise EvidenceError('missing_receive_time')
    run['first_recv_at']=min(run['first_recv_at'] or stamp,stamp)
    run['last_recv_at']=max(run['last_recv_at'] or stamp,stamp)
    if row['wire_type'] == 'binary': return
    if row['wire_type'] != 'text': raise EvidenceError('invalid_wire_type')
    event=bounded_json(wire)
    if not isinstance(event,dict): raise EvidenceError('invalid_text_envelope')
    kind=event.get('event_type',event.get('type','unknown'))
    if not isinstance(kind,str): raise EvidenceError('invalid_event_type')
    run['events'][kind]+=1
    payload=event.get('payload',{})
    if not isinstance(payload,dict): return
    if kind=='l2.book':
        run['l2_quality'][payload.get('quality','missing')]+=1
        feeds=payload.get('input_feed_sequences')
        if (not isinstance(feeds,dict) or not feeds
                or any(type(v) is not int or v < 0 for v in feeds.values())):
            run['l2_identity_missing']+=1; return
        normalized={**payload,'book_sequence':sum(feeds.values())}
        normal_id=fingerprint(normalized)
        run['l2_normalized'].add(normal_id)
        trigger=payload.get('trigger_event_id')
        epoch=tuple(payload.get(k) for k in ('source_id','symbol','source_session_id','source_generation'))
        if not isinstance(trigger,str) or any(x is None for x in epoch):
            run['l2_identity_missing']+=1; return
        key=(*epoch,trigger)
        prior=run['l2_groups'].get(key)
        if prior is None: run['l2_groups'][key]=[1,normal_id,False]
        else:
            prior[0]+=1
            prior[2] = prior[2] or prior[1]!=normal_id
    elif kind in ('bar.update','bar.final','bar.revision'):
        run['bar_business_count']+=1
        if all(type(payload.get(k)) is int for k in ('lineage_sequence_end',
               'lineage_current_generation_sequence_end','lineage_generation_end')):
            run['bar_lineage_present']+=1
        if kind=='bar.final':
            run['bar_final_count']+=1
            published=event.get('published_at_utc_ns');end=payload.get('bar_end_ns');late=payload.get('allowed_lateness_ns')
            if all(type(x) is int for x in (published,end,late)):
                run['final_delay_ns'].append(published-end)
                run['final_after_due_ns'].append(published-end-late)


def audit(package):
    capture=Path(package)/'capture'
    if capture.is_symlink() or not capture.is_dir(): raise EvidenceError('missing_capture')
    indices=sorted(capture.glob('index_*.jsonl'))
    if not indices or len(indices)>64: raise EvidenceError('index_count_limit')
    runs={}; rows=0; total=0; index_bytes=0; hashes=0
    with ExitStack() as stack:
        handles={}
        for index in indices:
            if index.is_symlink(): raise EvidenceError('index_symlink')
            with index.open('rb') as source:
                while line:=source.readline(MAX_FRAME+1):
                    rows+=1;index_bytes+=len(line)
                    if len(line)>MAX_FRAME or rows>MAX_ROWS or index_bytes>MAX_BYTES:
                        raise EvidenceError('index_budget_exceeded')
                    row=bounded_json(line); ref=row.get('wire_ref',{})
                    name=ref.get('shard');offset=ref.get('offset');length=ref.get('length')
                    if type(offset) is not int or type(length) is not int or offset<0 or not 0<length<=MAX_FRAME:
                        raise EvidenceError('invalid_wire_range')
                    total+=length
                    if total>MAX_BYTES: raise EvidenceError('wire_budget_exceeded')
                    path=safe_shard(capture,name)
                    if path not in handles: handles[path]=stack.enter_context(path.open('rb'))
                    handle=handles[path];handle.seek(offset);wire=handle.read(length)
                    if len(wire)!=length or hashlib.sha256(wire).hexdigest()!=row.get('wire_sha256'):
                        raise EvidenceError('wire_hash_mismatch')
                    if row.get('wire_length_bytes')!=length: raise EvidenceError('wire_length_mismatch')
                    hashes+=1
                    run_id=row.get('run_id')
                    if not isinstance(run_id,str) or not 0<len(run_id)<=256:
                        raise EvidenceError('invalid_run_id')
                    if run_id not in runs:
                        if len(runs)>=MAX_RUNS: raise EvidenceError('run_count_limit')
                        runs[run_id]=new_run()
                    observe(runs[run_id],row,wire)
    if not rows: raise EvidenceError('empty_capture')
    for run in runs.values():
        groups=run.pop('l2_groups');normalized=run.pop('l2_normalized')
        run['l2_unique_after_sequence_normalization']=len(normalized)
        run['l2_repeated_trigger_groups']=sum(v[0]>1 for v in groups.values())
        run['l2_repeated_trigger_state_conflicts']=sum(v[0]>1 and v[2] for v in groups.values())
        for key in ('final_delay_ns','final_after_due_ns'):
            values=run.pop(key)
            run[key+'_range']=[min(values),max(values)] if values else None
    return dict(integrity='PASS',aggregate_usable=len(runs)==1,
                reason='mixed_run_ids' if len(runs)!=1 else 'single_run_hashes_verified',
                market_acceptance='UNVERIFIED',indexed_frames=rows,verified_hashes=hashes,
                wire_bytes=total,runs=runs)


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('package',type=Path)
    args=parser.parse_args(argv)
    try: result=audit(args.package)
    except (OSError,ValueError,TypeError,KeyError) as error:
        # Never echo wire payloads, tokens or JSON decoder exception text.
        print(json.dumps(dict(integrity='FAIL',error_type=type(error).__name__,market_acceptance='UNVERIFIED')))
        return 2
    print(json.dumps(result,ensure_ascii=True,indent=2))
    return 0 if result['aggregate_usable'] else 1


if __name__=='__main__':
    raise SystemExit(main())
