"""Exact numeric comparison: binary64 repr, share scaling, price grid and Decimal28."""
import argparse
import json
import math
import random
import struct
import subprocess
from reference import ROOT, canonical
from realtime.split_runtime.l2_quantity import _shares, QuantityContractError
from realtime.split_runtime.l2_price_grid import PriceGrid, PriceGridError
import sys
sys.path.insert(0,str(ROOT/'verification/native/tools'))
from verify import dump, first_difference, digest

def run(exe,out):
    rng=random.Random(290013);inputs=[];expected=[]
    def case(value,scale=None,tick=None):
        row={'number':canonical(value)};answer={'repr':repr(value)}
        if scale is not None:
            row['scale']=scale
            try: answer['shares']=canonical(_shares(value,scale))
            except QuantityContractError: answer['shares']=None
        if tick is not None:
            row.update(tick=tick,allow_zero=True)
            try:
                grid=PriceGrid(tick);key=grid.key(value,allow_zero=True)
                answer.update(key=key,price=canonical(grid.price(key)))
            except PriceGridError: answer.update(key=None,price=None)
        inputs.append(row);expected.append(answer)
    for value in [0.0,-0.0,True,False,math.nan,math.inf,-math.inf,1e-5,1e16,0.29,0.001,2**53-1,2**53,2**64,10**200]:case(value,100,'0.01')
    for _ in range(12000):case(struct.unpack('>d',rng.getrandbits(64).to_bytes(8,'big'))[0])
    for _ in range(1200):case(rng.randrange(0,10**10)/100,100,'0.01')
    for tick in ['0.01','0.000000001','0.05','0.12345678901234567890123456789','1000000',
                 '1000000.0000000000000000000001','0.0000000009999999999999999999999']:
        for key in [0,1,2,17,10**6,2**52-1,2**53-1]:
            value=float(tick)*key
            for _ in range(6):case(value,1,tick);value=math.nextafter(value,math.inf)
    data=''.join(json.dumps(x)+'\n' for x in inputs).encode()
    result=subprocess.run([str(exe)],input=data,capture_output=True,timeout=120)
    actual=[json.loads(row) for row in result.stdout.splitlines()]
    diff=first_difference(expected,actual)
    report=dict(status='PASS' if result.returncode==0 and not diff else 'FAIL',cases=len(inputs),first_difference=diff,
                executable_sha256=digest(exe),stderr=result.stderr.decode('utf-8','replace'),seed=290013)
    if diff and len(actual)==len(expected):
        index=next(i for i,(a,b) in enumerate(zip(expected,actual)) if first_difference(a,b))
        report.update(failing_input=inputs[index],expected=expected[index],actual=actual[index])
    dump(out,report);return report

if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--exe',default=str(ROOT/'build/native-windows-release/Release/qmt-l2-numeric-probe.exe'));parser.add_argument('--output',required=True)
    args=parser.parse_args();r=run(args.exe,args.output);print(json.dumps(r));raise SystemExit(0 if r['status']=='PASS' else 1)
