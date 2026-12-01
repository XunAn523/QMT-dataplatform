import argparse,json,statistics,subprocess,time
from decimal import Decimal,localcontext
from reference import ROOT,MinuteFact,build_snapshot_minute
from fixtures import t,DAY,SYMBOL,PRECISE
def run(exe,count,repeats,output):
    start=t(9,30);baseline=MinuteFact(SYMBOL,'b',start-10**9,1,1,Decimal('10.12'),Decimal('100.01'),Decimal('12345678901234567890.123456789012345678'))
    facts=tuple(MinuteFact(SYMBOL,str(i),start+(i+1)*10**9,i+2,1,Decimal('10.13'),Decimal('101.02'),Decimal('12345678901234567891.123456789012345679')) for i in range(10))
    kw=dict(symbol=SYMBOL,trading_date=DAY,start_ns=start,end_ns=start+60*10**9,facts=facts,baseline=baseline,coverage_complete=True,unit_contract=PRECISE,include_closing_instant=False)
    native=[];python=[]
    for _ in range(repeats):
        native.append(json.loads(subprocess.check_output([str(exe),str(count)])));checksum=Decimal(0);begin=time.perf_counter()
        with localcontext() as context:
            context.prec=128
            for _ in range(count):checksum+=build_snapshot_minute(**kw).bar.amount
        elapsed=time.perf_counter()-begin;python.append(dict(seconds=elapsed,checksum=str(checksum),minutes_per_second=count/elapsed))
    assert all(n['checksum']==p['checksum'] for n,p in zip(native,python))
    result=dict(status='PASS',native=native,python=python,speedup=statistics.median(p['seconds'] for p in python)/statistics.median(n['seconds'] for n in native),iterations=count,repeats=repeats,scope='10-fact minute kernel, developer CPU, excludes SDK/JSON/I/O; no production throughput or 5500-symbol SLA')
    output.write_text(json.dumps(result,indent=2,sort_keys=True)+'\n',encoding='utf-8');return result
if __name__=='__main__':
    from pathlib import Path
    p=argparse.ArgumentParser();p.add_argument('--output',type=Path,required=True);p.add_argument('--iterations',type=int,default=10000);p.add_argument('--repeats',type=int,default=3);p.add_argument('--exe',default=str(ROOT/'build/native-windows-release/Release/qmt-l1-benchmark.exe'));a=p.parse_args();print(json.dumps(run(a.exe,a.iterations,a.repeats,a.output)))
