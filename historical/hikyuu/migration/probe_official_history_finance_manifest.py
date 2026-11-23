"""Read Hikyuu's official TDX historical-finance file manifest; no downloads or DB writes."""
import argparse
import datetime as dt
import hashlib
import ipaddress
import json
from pathlib import Path
import re
import tempfile

from import_first_daily_batch import durable_json
from test_qmt_isolated import BASE, PYTHON

GUI_SHA256='aeb411f7ce8ffbdff8610963ca742e23f9a8d8471e9add38dd5d81be88f38205'
DEFAULT_TDX_HOST='120.76.152.87'
MANIFEST_NAME='tdxfin/gpcw.txt'
ENTRY=re.compile(r'^gpcw([0-9]{8})[.]zip,([0-9a-fA-F]{32}),([0-9]+)$')


def normalize_manifest_response(raw):
    # pytdx.get_report_file_by_size returns a bytearray on success.
    if not isinstance(raw,(bytes,bytearray)):
        raise ValueError('TDX manifest response was not binary data')
    return bytes(raw)


def parse_manifest(raw):
    lines=raw.decode('utf-8-sig').splitlines()
    result=[]
    seen=set()
    for line in lines:
        line=line.strip()
        if not line: continue
        match=ENTRY.fullmatch(line)
        if not match: raise ValueError('Unexpected official finance manifest entry: '+line[:120])
        stamp,digest,size=match.groups()
        dt.datetime.strptime(stamp,'%Y%m%d')
        filename='gpcw'+stamp+'.zip'
        if filename in seen: raise ValueError('Duplicate official finance file: '+filename)
        seen.add(filename)
        size=int(size)
        if not 0<size<2_000_000_000: raise ValueError('Invalid official finance file size: '+filename)
        result.append(dict(filename=filename,file_date=int(stamp),md5=digest.lower(),bytes=size))
    if not result: raise ValueError('Official finance manifest is empty')
    return sorted(result,key=lambda row:row['file_date'])


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--tdx-host',default=DEFAULT_TDX_HOST)
    parser.add_argument('--tdx-port',type=int,default=7709)
    args=parser.parse_args()
    ipaddress.ip_address(args.tdx_host)
    if not 1<=args.tdx_port<=65535: raise ValueError('Invalid TDX port')
    gui=Path(PYTHON).parent.parent/'lib/python3.12/site-packages/hikyuu/gui/data/ImportHistoryFinanceTask.py'
    if hashlib.sha256(gui.read_bytes()).hexdigest()!=GUI_SHA256:
        raise ValueError('Installed Hikyuu historical-finance workflow changed')
    out=Path(tempfile.mkdtemp(prefix='official_history_manifest_',dir=BASE))
    report=dict(status='PROBING_NO_DATABASE_WRITES',production_writes=False,
                downloaded_finance_archives=False,report_directory=str(out),
                tdx_host=args.tdx_host,tdx_port=args.tdx_port,gui_sha256=GUI_SHA256)
    try:
        from pytdx.hq import TdxHq_API
        api=TdxHq_API()
        if not api.connect(args.tdx_host,args.tdx_port,time_out=5):
            raise ConnectionError('Official TDX finance server connection failed')
        try:
            raw=api.get_report_file_by_size(MANIFEST_NAME)
        finally:
            api.disconnect()
        raw=normalize_manifest_response(raw)
        entries=parse_manifest(raw)
        raw_path=out/'gpcw.txt'
        raw_path.write_bytes(raw)
        durable_json(out/'manifest.json',entries)
        report.update(status='OFFICIAL_HISTORY_MANIFEST_ONLY',manifest_sha256=hashlib.sha256(raw).hexdigest(),
                      archive_count=len(entries),first_file_date=entries[0]['file_date'],
                      last_file_date=entries[-1]['file_date'],total_archive_bytes=sum(r['bytes'] for r in entries),
                      manifest_file=str(out/'manifest.json'),raw_manifest_file=str(raw_path),entries=entries)
    except Exception as exc:
        report.update(status='STOPPED_NO_DATABASE_WRITES',error=str(exc))
        raise
    finally:
        durable_json(out/'report.json',report)
        print(json.dumps(report,ensure_ascii=False,indent=2),flush=True)


if __name__=='__main__': main()
