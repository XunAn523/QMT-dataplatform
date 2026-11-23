"""Independent offline replay of fixed parser-input bodies, not a production decoder."""
import argparse
from decimal import Decimal
from pathlib import Path
import tempfile

from prepare_hikyuu_detail_market_release import BASE
from probe_hikyuu_detail_market_day import save
from probe_hikyuu_detail_captured_sample import PLAN_SHA, DAY
from review_hikyuu_detail_mapping import read, sha, canonical, verify_receipt

BODY_HASHES={0:'e462d919213f392c5d8e6d319cee601f481d998ac6cdd16812baabcfb8e7bbba',
             2000:'e20375243e484606332e84aa8776921ab7a3b31c00433dbccf1fb459ecba7d01'}


def integer(body,start):
    if start>=len(body): raise ValueError('Truncated integer')
    first=body[start]
    digits=[first & 63]
    cursor=start+1
    continuation=bool(first & 128)
    while continuation:
        if cursor>=len(body) or cursor-start>=6: raise ValueError('Truncated/oversized integer')
        byte=body[cursor]
        digits.append(byte & 127)
        continuation=bool(byte & 128)
        cursor+=1
    magnitude=digits[0]+sum(value*2**(6+7*i) for i,value in enumerate(digits[1:]))
    value=-magnitude if first & 64 else magnitude
    return dict(start=start,end=cursor,hex=body[start:cursor].hex(),value=value)


def decode(body):
    if len(body)<6: raise ValueError('Truncated header')
    count=int.from_bytes(body[:2],'little')
    cursor=6
    price=0
    rows=[]
    traces=[]
    for position in range(count):
        if cursor+2>len(body): raise ValueError('Truncated minute')
        minute=int.from_bytes(body[cursor:cursor+2],'little')
        if minute>=1440: raise ValueError('Invalid minute')
        cursor+=2
        fields=[]
        for _ in range(4):
            field=integer(body,cursor)
            fields.append(field)
            cursor=field['end']
        price+=fields[0]['value']
        volume=fields[1]['value']
        if not 0<=volume<2**32: raise ValueError('Quantity outside diagnostic uint32 hypothesis')
        row=dict(time=f'{minute//60:02d}:{minute%60:02d}',price=price/100,vol=volume,buyorsell=fields[2]['value'])
        rows.append(row)
        traces.append(dict(position=position,raw=row,quantity_bytes=fields[1],price_delta_bytes=fields[0],
            direction_bytes=fields[2],discarded_field_bytes=fields[3],
            minus_2_pow_32_hypothesis=volume-2**32 if volume>=2**31 else None))
    if cursor!=len(body): raise ValueError('Unconsumed response bytes')
    return rows,traces


def hypothesis(rows,amount):
    large=[r for r in rows if r['vol']>=2**31]
    total=sum(r['vol'] for r in rows)
    signed=total-len(large)*2**32
    return dict(rows=len(rows),large_quantity_rows=len(large),unchanged_normal_rows=len(rows)-len(large),
        original_sum=total,hypothetical_signed_sum=signed,hypothetical_amount_x100=signed*100,
        reference_amount=str(amount),relative_amount_difference_percent=str((Decimal(signed*100)/amount-1)*100),
        interpretation='ARITHMETIC_HYPOTHESIS_ONLY_NOT_PROTOCOL_OR_BUSINESS_VALIDATION')


def run(root,source,output):
    report=read(root/'report.json')
    if report['status']!='TDX_DETAIL_PROTOCOL_QUANTITY_CAPTURED_NO_WRITES': raise ValueError('Wrong capture status')
    _,payload=verify_receipt(source/'SH000170'/str(DAY),PLAN_SHA,'SH000170',DAY)
    amount=Decimal(str(payload['DAY_reference'][0]['amount']))
    if amount<=0: raise ValueError('Invalid reference amount')
    results=[]
    unique_rows=[]
    for offset,expected in BODY_HASHES.items():
        for repeat in (1,2):
            prefix=f'page_{offset}_repeat_{repeat}'
            body=(root/(prefix+'.body.bin')).read_bytes()
            if sha(body)!=expected: raise ValueError('Pinned response body changed')
            rows,traces=decode(body)
            saved=read(root/(prefix+'.decoded.json'))
            if saved!={'rows':rows,'quantity_traces':traces}: raise ValueError('Independent replay differs from captured parser')
            captures=[c for c in report['captures'] if c['offset']==offset and c['repeat']==repeat]
            if len(captures)!=1 or captures[0]['decoded_sha256']!=sha(canonical(rows)):
                raise ValueError('Captured decoded receipt differs')
            results.append(dict(offset=offset,repeat=repeat,rows=len(rows),all_fields_and_spans_exact=True))
            if repeat==1:
                unique_rows.extend(rows)
                save(output/(prefix+'-independent.json'),dict(rows=rows,traces=traces))
    if unique_rows!=payload['TRANSACTION']: raise ValueError('Protocol pages differ from original snapshot')
    save(output/'large-quantity-records.json',[r for r in unique_rows if r['vol']>=2**31])
    return dict(status='TDX_DETAIL_PROTOCOL_INDEPENDENT_REPLAY_VERIFIED_NO_WRITES',production_writes=False,
        network_requests=0,body_sha256=BODY_HASHES,replays=results,diagnostic=hypothesis(unique_rows,amount),
        production_correction_authorized=False,root_cause_proven=False,
        limitation='Independent implementation of observed encoding; does not establish intended field semantics.')


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--protocol-directory',type=Path,required=True)
    parser.add_argument('--source-directory',type=Path,required=True)
    args=parser.parse_args()
    parent=BASE/'detail_protocol_replay_20261027'
    parent.mkdir(parents=True,exist_ok=True)
    output=Path(tempfile.mkdtemp(prefix='run_',dir=parent))
    try: result=run(args.protocol_directory,args.source_directory,output)
    except Exception as exc:
        result=dict(status='TDX_DETAIL_PROTOCOL_REPLAY_STOPPED_NO_WRITES',production_writes=False,
                    network_requests=0,error_type=type(exc).__name__,error=str(exc))
    result['report_directory']=str(output)
    save(output/'report.json',result)
    print(canonical(result).decode(),flush=True)
    if 'error' in result: raise SystemExit(1)


if __name__=='__main__': main()
