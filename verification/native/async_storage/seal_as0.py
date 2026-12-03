"""Seal the final AS0 contract separately from the retained baseline execution."""
import argparse
import json
from pathlib import Path
import statistics
import subprocess
import sys
import xml.etree.ElementTree as ET
ROOT=Path(__file__).resolve().parents[3]
sys.path.insert(0,str(ROOT))
from verification.native.async_storage.as0 import HERE, inventory, validate_contract
from verification.native.local_delivery.verify import save,digest

def seal(output):
    raw=json.loads((output/'result.json').read_text())
    assert raw['status']=='PASS' and raw['stage']=='AS0'
    contract=json.loads((HERE/'contract.json').read_text());validate_contract(contract)
    migrations=json.loads((HERE/'migration_map.json').read_text())
    assigned={p:g for g in migrations['groups'] for p in g['paths']}
    inv=inventory()
    assert set(assigned)=={x['path'] for x in inv['sqlite']}
    assert all((ROOT/p).is_file() for g in migrations['groups'] for p in g['tests'])
    for item in inv['sqlite']:
        group=assigned[item['path']]
        item.update(group=group['id'],stage=group['stage'],disposition=group['target'])
    # Prove the runtime used for baseline has not been changed while contracts
    # and inventory annotations were finalized. No baseline result is rewritten.
    tracked=subprocess.check_output(['git','diff','--name-only',contract['reference_commit'],'--','realtime','native/qmt'],cwd=ROOT,text=True)
    assert not tracked.strip(), 'runtime changed before AS0 seal'
    binaries=json.loads((output/'binaries.json').read_text())
    assert all(digest(ROOT/'build/native-windows-release/Release'/n)==h for n,h in binaries.items())
    tests=list(ET.parse(output/'contracts-final.xml').getroot().iter('testcase'))
    assert len(tests)==10 and not any(t.find(k) is not None for t in tests for k in ('failure','error','skipped'))
    baseline=json.loads((output/'latency_baseline.json').read_text())
    assert baseline['status']=='PASS' and len(baseline['runs'])==6
    limits={b:statistics.median(r['delivery_us']['p99'] for r in baseline['runs'] if r['backend']==b)*1.2
            for b in ('inproc_spsc','win_shm_spsc')}
    save(output/'inventory-final.json',inv)
    save(output/'contracts-final.json',contract)
    save(output/'migrations-final.json',migrations)
    frozen={p.name:digest(p) for p in HERE.iterdir() if p.is_file() and p.suffix in {'.py','.json','.sql'}}
    result=dict(stage='AS0',status='PASS',baseline_report='result.json',baseline_runtime_unchanged=True,
                contract_tests=len(tests),sqlite_files=len(inv['sqlite']),io_candidate_files=len(inv['storage_call_candidates']),
                migration_groups=len(migrations['groups']),contract_sources=frozen,p99_reference_limits_us=limits,
                latency_policy='1.20 ratio; AS6 still requires contemporaneous paired baseline',
                storage_observation='retained native/local test data measured; Docker peak growth not independently sampled in baseline',
                current_host_only=True,real_sdk='UNVERIFIED',independent_multihost='UNVERIFIED')
    save(output/'AS0.result.json',result)
    save(output/'AS0.artifacts.json',{p.relative_to(output).as_posix():digest(p) for p in output.rglob('*') if p.is_file() and p.name!='AS0.artifacts.json'})
    print(json.dumps(result),flush=True)

if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--output',type=Path,required=True)
    seal(parser.parse_args().output.resolve())
