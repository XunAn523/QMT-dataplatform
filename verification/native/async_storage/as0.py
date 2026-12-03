"""Freeze storage dependencies, contracts and an honest current-host baseline."""
import argparse
import ast
import csv
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
HERE = Path(__file__).resolve().parent
from verification.native.local_delivery.verify import save, digest


def inventory():
    paths = subprocess.check_output(['git', 'ls-files', '-z'], cwd=ROOT).decode().split('\0')
    hits, io = [], []
    for name in paths:
        p = ROOT / name
        if not name.startswith(('realtime/', 'native/qmt/', 'scripts/', 'deploy/')):
            continue
        if '/tests/' in name or '/third_party/' in name or p.suffix not in {'.py','.cpp','.hpp','.cmake','.json','.ps1','.sh'}:
            continue
        if not p.is_file():
            continue
        text = p.read_text(encoding='utf-8-sig')
        lines = [i for i, line in enumerate(text.splitlines(), 1) if re.search(r'sqlite3|sqlite_orm|qmt_sqlite|l1_sqlite|\.sqlite', line, re.I)]
        if lines:
            stage = ('AS3' if '/fit_archive/' in name else
                     'AS4' if any(s in name for s in ('l1_minute_wal','l1_loss_spool','split_runtime/infra','l1_service','l1_sqlite','l1_replay')) else 'AS5')
            hits.append(dict(path=name, sha256=digest(p), lines=lines, stage=stage,
                             disposition='replace_supported_entry_or_explicitly_retire_with_replacement'))
        if name.startswith('realtime/') and p.suffix == '.py':
            tree = ast.parse(text, filename=name)
            calls = []
            for node in ast.walk(tree):
                if isinstance(node, ast.Call):
                    target = ast.unparse(node.func)
                    if re.search(r'(^open$|\.(open|fsync|fdatasync|write_bytes|write_text|read_bytes|read_text|connect|execute|executemany|unlink|rename|replace|mkdir|flush)$)', target):
                        calls.append(dict(line=node.lineno, target=target))
            if calls:
                io.append(dict(path=name, sha256=digest(p), calls=sorted(calls,key=lambda v:v['line']),
                               disposition='audit_AS5_io_thread_or_pre_source_ready_management_only'))
    return dict(sqlite=hits, storage_call_candidates=io)


def validate_contract(c):
    assert c['schema'] == 'qmt.async-storage.contract.v1'
    assert not c['admission_is_durable'] and not c['completion_order_is_business_order']
    assert c['unknown_requires_reconciliation'] and c['reserved_publication_restart'] == 'suppress'
    assert c['publication_authority']=='postgresql' and c['publication_max_keys']==5
    assert c['l1_owner']=='single_global_prefix' and c['l2_recovery']=='live_only_new_baseline'
    j,l=c['journal'],c['limits']
    assert sum(n for _,n in j['fields'])==j['header_bytes']==128
    assert sum(n for _,n in j['trailer_fields'])==j['trailer_bytes']==48
    assert sum(n for _,n in j['checkpoint_fields'])==j['checkpoint_bytes']==4096
    assert l['request_bytes']+j['header_bytes']+j['trailer_bytes'] <= l['physical_segment_bytes']
    assert l['request_bytes']<=l['queue_bytes']<=l['pool_bytes']
    assert 0<l['reserve_control_items']<l['queue_items']
    assert l['case_growth_bytes']<=l['stage_growth_bytes']
    assert c['mock']['symbols']==100 and c['mock']['business_consumers']==1
    assert c['performance_gate']['p99_median_ratio_max']==1.2


def environment():
    return dict(platform=sys.platform,python=sys.version,commit=subprocess.check_output(
        ['git','rev-parse','HEAD'],cwd=ROOT,text=True).strip(),
        disks={drive:shutil.disk_usage(drive)._asdict() for drive in ('C:/','D:/') if Path(drive).exists()},
        sampled_utc=time.strftime('%Y-%m-%dT%H:%M:%SZ',time.gmtime()))


def run(args, log, timeout=600, env=None):
    with log.open('wb') as out:
        done=subprocess.run(list(map(str,args)),cwd=ROOT,env=env,stdout=out,stderr=subprocess.STDOUT,timeout=timeout)
    if done.returncode:
        raise RuntimeError('failed '+log.name+' (retained log)')


def accept(output, *, baseline=True):
    output.mkdir(parents=True,exist_ok=False)
    c=json.loads((HERE/'contract.json').read_text());validate_contract(c)
    save(output/'contract.json',c)
    save(output/'environment-start.json',environment())
    cases=[]
    try:
        inv=inventory()
        migrations=json.loads((HERE/'migration_map.json').read_text())
        assigned={p:g for g in migrations['groups'] for p in g['paths']}
        assert len(assigned)==sum(len(g['paths']) for g in migrations['groups'])
        assert {v['path'] for v in inv['sqlite']}==set(assigned), 'unclassified or stale SQLite inventory'
        for item in inv['sqlite']:
            group=assigned[item['path']]
            item.update(group=group['id'],stage=group['stage'],disposition=group['target'])
        assert all((ROOT/p).is_file() for g in migrations['groups'] for p in g['tests'])
        save(output/'migrations.json',migrations)
        save(output/'inventory.json',inv)
        assert inv['sqlite'] and inv['storage_call_candidates']
        matrix=list(csv.DictReader((ROOT/'verification/native/rule_matrix.csv').open(encoding='utf-8-sig')))
        assert matrix and all((ROOT/p).is_file() for row in matrix for p in row['baseline_tests'].split(';'))
        save(output/'rules.json',matrix)
        save(output/'inputs.json',dict(contract_sha256=digest(HERE/'contract.json'),
                                      rule_matrix_sha256=digest(ROOT/'verification/native/rule_matrix.csv')))
        cases.append(dict(name='contracts_inventory_rules',status='PASS',sqlite_files=len(inv['sqlite']),
                          io_candidate_files=len(inv['storage_call_candidates']),rules=len(matrix)))
        native=ROOT/'build/native-windows-release/Release'
        save(output/'binaries.json',{p.name:digest(p) for p in native.iterdir() if p.suffix in {'.exe','.dll'}})
        for stage,lane in (('p2','l2'),('p3','l1')):
            command=[sys.executable,ROOT/f'verification/native/{stage}/check.py','--exe',native/f'qmt-{lane}-replay.exe','--output',output/stage]
            if stage=='p2':command+=['--seeds','16','--steps','400']
            print('RUN',stage,flush=True);run(command,output/(stage+'.txt'))
            r=json.loads((output/stage/'differential.json').read_text())
            assert r['status']=='PASS'
            cases.append(dict(name=stage,status='PASS',cases=r['case_count'],steps=r['step_count']))
        if baseline:
            from verification.native.p4.accept import clickhouse
            from verification.native.local_delivery.service_samples import requests
            from verification.native.local_delivery.fixtures import universe
            from realtime.fit_archive.records import canonical
            from verification.native.local_delivery.sample_check import inspect
            sample=list(requests(universe(100),4550))
            sizes=[len(canonical(r)) for r in sample]
            save(output/'input_sizes.json',dict(count=len(sample),mean_bytes=sum(sizes)/len(sizes),max_bytes=max(sizes),
                sha256=hashlib.sha256(b''.join(canonical(r)+b'\n' for r in sample)).hexdigest(),
                bound_source='native MAX_FRAME and fit_archive MAX_BYTES; not inferred from observed mean',
                archive_request_max_bytes=16*1024*1024))
            scratch=ROOT/'build/async-storage-as0-baseline'
            if scratch.exists():raise RuntimeError('baseline scratch already exists; select a fresh attempt')
            scratch.mkdir()
            results=[]
            with clickhouse('clickhouse/clickhouse-server:24.8',dict(os.environ,PYTHONUTF8='1')) as (env,infra):
                save(output/'infrastructure.json',infra)
                for repeat in range(3):
                    for backend in ('inproc_spsc','win_shm_spsc'):
                        name=f'{backend}-{repeat+1}';report=output/(name+'.json')
                        print('RUN baseline',name,flush=True)
                        run([sys.executable,ROOT/'verification/native/local_delivery/service_samples.py',
                             '--backend',backend,'--rate','350','--seconds','10','--warmup','3',
                             '--timing','unbound_above_normal','--work',scratch/name,'--output',report,'--trace'],
                            output/(name+'.txt'),timeout=240,env=env)
                        data=json.loads(report.read_text())
                        inspect(Path(str(report)+'.csv'),data,100,350,10,3,sequence_offset=2)
                        archive=data['archive']
                        assert all(archive[k]==4552 for k in ('journal_rows','parquet_rows','clickhouse_rows'))
                        assert not archive['health']['dropped'] and data['processing_drain_seconds']<=5
                        sizes_now=sum(p.stat().st_size for p in scratch.rglob('*') if p.is_file())
                        if sizes_now>c['limits']['stage_growth_bytes']:raise RuntimeError('stage data budget exceeded')
                        results.append(dict(backend=backend,repeat=repeat+1,delivery_us=data['delivery_us'],
                                            processing_drain_seconds=data['processing_drain_seconds'],retained_bytes=sizes_now))
            save(output/'latency_baseline.json',dict(status='PASS',runs=results,scope='current_host_mock_100_symbols'))
            cases.append(dict(name='latency_baseline',status='PASS',runs=len(results),samples=21000))
        result=dict(stage='AS0',status='PASS' if baseline else 'INCOMPLETE',cases=cases,
                    scope='contract_freeze_and_current_host_mock',production='UNVERIFIED')
    except Exception as e:
        result=dict(stage='AS0',status='FAIL',cases=cases,error=type(e).__name__+': '+str(e))
    save(output/'environment-end.json',environment())
    save(output/'result.json',result)
    save(output/'artifacts.json',{p.relative_to(output).as_posix():digest(p) for p in output.rglob('*') if p.is_file() and p.name!='artifacts.json'})
    print(json.dumps(result),flush=True)
    return result['status']=='PASS'


if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--output',required=True,type=Path)
    parser.add_argument('--without-baseline',action='store_true')
    args=parser.parse_args()
    raise SystemExit(0 if accept(args.output.resolve(),baseline=not args.without_baseline) else 1)
