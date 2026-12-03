"""Bounded trace/on-off experiments with required archives; not a latency SLO gate."""
import argparse,json,os,subprocess,sys
from pathlib import Path
from uuid import uuid4
ROOT=Path(__file__).resolve().parents[3]
sys.path.insert(0,str(ROOT))
from verification.native.local_delivery.ld5 import sources
from verification.native.local_delivery.verify import save,digest
from verification.native.local_delivery.trace_check import analyze
from verification.native.local_delivery.sample_check import inspect
from verification.native.p4.accept import clickhouse


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--seconds',type=int,default=10)
    parser.add_argument('--repeats',type=int,default=1)
    parser.add_argument('--timing',default='pinned_above_normal')
    parser.add_argument('--matrix',action='store_true')
    args=parser.parse_args()
    if not 1<=args.seconds<=30 or not 1<=args.repeats<=3:raise ValueError('bounded experiment')
    output=args.output.resolve();output.mkdir(exist_ok=False,parents=True)
    work=Path('C:/Users/94915/Documents/ChatGPT/data_platform')/('tail-'+uuid4().hex[:12]);work.mkdir()
    frozen=sources();save(output/'sources.json',frozen)
    native=ROOT/'build/native-windows-release/Release'
    binaries={p.name:digest(p) for p in native.iterdir() if p.suffix in ('.exe','.dll')};save(output/'binaries.json',binaries)
    save(output/'plan.json',dict(scope='100 stocks / 1 C++ business consumer / 350 total inputs per second',
        seconds=args.seconds,warmup=3,repeats=args.repeats,timing=args.timing,trace_modes=[True] if args.matrix else [False,True],
        profiles=['normal','unbound_above_normal','pinned_above_normal'] if args.matrix else [args.timing],
        max_input_drain_seconds=5,ingress_capacity=4096,journal_capacity=4096,archive_group_seconds=1.0,
        interpretation='paired measurement, no automatic microsecond-tail claim'))
    results=[]
    try:
        with clickhouse('clickhouse/clickhouse-server:24.8',dict(os.environ,PYTHONUTF8='1')) as (env,infra):
            save(output/'infrastructure.json',infra)
            for repeat in range(args.repeats):
                for backend in ('inproc_spsc','win_shm_spsc'):
                    timings=['normal','unbound_above_normal','pinned_above_normal'] if args.matrix else [args.timing]
                    timings=timings[repeat%len(timings):]+timings[:repeat%len(timings)]
                    runs=[(timing,tracing) for timing in timings for tracing in
                        ([True] if args.matrix else ((False,True) if repeat%2==0 else (True,False)))]
                    for timing,tracing in runs:
                        name=f'{backend}-{timing}-{repeat+1}-trace{int(tracing)}';report=output/(name+'.json')
                        command=[sys.executable,ROOT/'verification/native/local_delivery/service_samples.py',
                            '--backend',backend,'--rate','350','--seconds',str(args.seconds),'--timing',timing,
                            '--work',work/name,'--output',report]
                        if tracing:command.append('--trace')
                        print('RUN',name,flush=True)
                        with (output/(name+'.txt')).open('wb') as log:
                            completed=subprocess.run(list(map(str,command)),cwd=ROOT,env=env,stdout=log,stderr=subprocess.STDOUT,timeout=240)
                        if completed.returncode:raise RuntimeError(name+' failed')
                        data=json.loads(report.read_text());inspect(Path(str(report)+'.csv'),data,100,350,args.seconds,3,sequence_offset=2)
                        archive=data['archive'];expected=350*(args.seconds+3)+2
                        if (data['ingress_capacity']!=4096 or archive['capacity']!=4096 or archive['group_seconds']!=1.0
                                or not 0<=data['processing_drain_seconds']<=5):
                            raise RuntimeError('input drain or buffer budget '+name)
                        if any(archive[k]!=expected for k in ('journal_rows','parquet_rows','clickhouse_rows')) or archive['health']['dropped']:
                            raise RuntimeError('archive reconciliation '+name)
                        if results and data['input_sha256']!=results[0]['input_sha256']:raise RuntimeError('input identity changed')
                        row=dict(run=name,backend=backend,timing=timing,tracing=tracing,delivery_us=data['delivery_us'],
                            input_sha256=data['input_sha256'],source_offer_seconds=data['source_offer_seconds'],
                            processing_drain_seconds=data['processing_drain_seconds'],ingress=data['ingress_metrics'],archive=data['archive'])
                        if tracing:
                            details=analyze(str(report)+'.trace',str(report)+'.csv',350*(args.seconds+3),1050,data['clock_frequency'])
                            save(output/(name+'-stages.json'),details)
                            row.update(over_1ms=details['over_1ms'],stages_us=details['stages_us'])
                        results.append(row);print(json.dumps(row),flush=True)
        if sources()!=frozen or any(digest(native/n)!=h for n,h in binaries.items()):raise RuntimeError('candidate changed')
        result=dict(status='PASS',scope='bounded measurement and integrity only',results=results,work=str(work))
    except Exception as exc:result=dict(status='FAIL',error=str(exc),results=results,work=str(work))
    save(output/'result.json',result)
    return 0 if result['status']=='PASS' else 1
if __name__=='__main__':raise SystemExit(main())
