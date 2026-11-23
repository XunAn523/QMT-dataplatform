"""Capture parser-input response bodies and quantity byte spans; no DB writes."""
import argparse
import importlib
import inspect
from pathlib import Path
import tempfile
import time

from probe_hikyuu_detail_residual_nodes import primary_endpoint
from prepare_hikyuu_detail_market_release import BASE
from probe_hikyuu_detail_market_day import save
from review_hikyuu_detail_mapping import canonical, sha

PARSER_SHA='207c496eb1d35e2b90a8665439c0d56303d5b03375b17f4a484b6af0c2c1ff62'
HELPER_SHA='1574270eee7da0313dcc753e2fa50c61fbf6305541967d974944bc28effa2772'


def trace_response(module, original_parse, instance, body):
    helper=module.get_price
    calls=[]
    def tracked(buffer,position):
        value,end=helper(buffer,position)
        calls.append(dict(start=position,end=end,hex=bytes(buffer[position:end]).hex(),value=value))
        return value,end
    module.get_price=tracked
    try: rows=original_parse(instance,body)
    finally: module.get_price=helper
    if len(calls)!=4*len(rows): raise ValueError('Unexpected parser field count')
    quantities=[]
    for index,row in enumerate(rows):
        fields=calls[index*4:index*4+4]
        if fields[1]['value']!=row['vol']: raise ValueError('Quantity trace differs')
        quantities.append(dict(position=index,raw=row,quantity_bytes=fields[1],
            price_delta_bytes=fields[0],direction_bytes=fields[2],discarded_field_bytes=fields[3],
            minus_2_pow_32_hypothesis=row['vol']-2**32 if row['vol']>=2**31 else None))
    return rows,quantities


def run(output):
    from pytdx.hq import TdxHq_API
    module=importlib.import_module('pytdx.parser.get_history_transaction_data')
    helper=importlib.import_module('pytdx.helper')
    for obj,expected in ((module,PARSER_SHA),(helper,HELPER_SHA)):
        raw=Path(obj.__file__).read_bytes()
        if sha(raw)!=expected: raise ValueError('Installed parser/helper differs from reviewed evidence')
        (output/(obj.__name__+'.py')).write_bytes(raw)
    host,port=primary_endpoint()
    cls=module.GetHistoryTransactionData
    original=cls.parseResponse
    active={}
    captures=[]
    def wrapped(instance,body):
        if not active: raise ValueError('Unexpected transaction parser invocation')
        prefix=active['prefix']
        raw=bytes(body)
        (output/(prefix+'.body.bin')).write_bytes(raw)
        rows,quantities=trace_response(module,original,instance,body)
        save(output/(prefix+'.decoded.json'),dict(rows=rows,quantity_traces=quantities))
        flagged=[r for r in quantities if r['raw']['vol']>=2**31]
        captures.append(dict(**active,body_sha256=sha(raw),body_bytes=len(raw),rows=len(rows),
            decoded_sha256=sha(canonical(rows)),large_quantity_rows=len(flagged),
            large_quantity_examples=flagged[:12]))
        return rows
    cls.parseResponse=wrapped
    api=None
    try:
        api=TdxHq_API(raise_exception=True,auto_retry=False)
        if not api.connect(host,port,time_out=5): raise ConnectionError('TDX unavailable')
        for offset in (0,2000):
            for repeat in (1,2):
                active.clear()
                active.update(prefix='page_'+str(offset)+'_repeat_'+str(repeat),offset=offset,repeat=repeat)
                count=len(captures)
                time.sleep(.1)
                rows=api.get_history_transaction_data(1,'000170',offset,2000,20261023)
                if not isinstance(rows,list) or not rows or len(captures)!=count+1:
                    raise ValueError('Missing instrumented nonempty response')
                save(output/'progress.json',captures)
    finally:
        cls.parseResponse=original
        if api is not None: api.disconnect()
    return dict(status='TDX_DETAIL_PROTOCOL_QUANTITY_CAPTURED_NO_WRITES',production_writes=False,
        identity='SH000170',day=20261023,host=host,port=port,captures=captures,
        helper_get_price_source=inspect.getsource(helper.get_price),
        response_basis='PARSER_INPUT_BODY_AFTER_TRANSPORT_DECOMPRESSION_NOT_FULL_TCP_CAPTURE',
        comparisons={str(offset):dict(body_equal=len({r['body_sha256'] for r in captures if r['offset']==offset})==1,
            decoded_equal=len({r['decoded_sha256'] for r in captures if r['offset']==offset})==1) for offset in (0,2000)},
        root_cause_proven=False,production_values_modified=False)


def main():
    argparse.ArgumentParser(description=__doc__).parse_args()
    parent=BASE/'detail_protocol_quantity_20261027'
    parent.mkdir(parents=True,exist_ok=True)
    output=Path(tempfile.mkdtemp(prefix='run_',dir=parent))
    try: result=run(output)
    except Exception as exc:
        result=dict(status='TDX_DETAIL_PROTOCOL_QUANTITY_STOPPED_NO_WRITES',production_writes=False,
                    error_type=type(exc).__name__,error=str(exc))
    result['report_directory']=str(output)
    save(output/'report.json',result)
    print(canonical(result).decode(),flush=True)
    if 'error' in result: raise SystemExit(1)


if __name__=='__main__': main()
