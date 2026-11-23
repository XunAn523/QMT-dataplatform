"""Capture four already-finished history symbols for nonproduction daily tests."""
import hashlib
import json
import os
from pathlib import Path
import posixpath
import socket
import sys
from datetime import datetime, timedelta, timezone

sys.path.insert(0, str(Path.cwd()))
import historical.hikyuu.ingest as ingest
if str(Path(__file__).resolve().parent) not in ingest.__path__:
    # Namespace packages expose _NamespacePath, which does not support insert.
    ingest.__path__ = [str(Path(__file__).resolve().parent), *ingest.__path__]
from historical.hikyuu.ingest.collect_daily_market_candidate import collect_candidate, INTRADAY, LONG
from historical.hikyuu.ingest.collect_terminal_sample import verify_connection
from historical.hikyuu.ingest.market_minute_contract import expected_quarters
from historical.hikyuu.ingest.run_terminal_holdings_backfill import deliver, load_state, save
from historical.hikyuu.ingest.terminal_minute_schedule import task_id

MARKET_SHA = '579ab228f75c337b973cb603afc7c24ddae45b8b642084ae330772920d722330'
SYMBOLS = ('600519.SH','510300.SH','000001.SH','920339.BJ')
TRADE_DAY = '2026-11-03'


def verify_finished(root, code):
    if code not in SYMBOLS:
        raise ValueError('Probe symbol outside reviewed first batch')
    marker = load_state(root/'batch-0000.json')
    if (marker.get('schema') != 'terminal-market-quarter-batch-done-v1'
            or marker.get('plan_sha256') != MARKET_SHA or marker.get('batch_index') != 0
            or marker.get('total_tasks') != 900):
        raise ValueError('Historical batch 1 is not complete')
    for window in expected_quarters():
        state = load_state(root/'tasks'/(task_id(code,window)+'.json'))
        if (state.get('code') != code or state.get('start') != window['start'] or state.get('end') != window['end']
                or state.get('status') not in ('ACK_VERIFIED','EMPTY_UNRESOLVED','REVIEW_REQUIRED','PRE_LISTING_EXCLUDED')):
            raise ValueError('Probe symbol history has unfinished work')
        if (state['status'] == 'ACK_VERIFIED' and (state.get('cache_cleanup') or {}).get('status') not in
                ('CLEANED','NO_FILE','DEFERRED','COVERED_BY_GROUP')):
            raise ValueError('Probe symbol has unfinished cache operation')


def build_bundle(samples):
    if [sample[0]['code'] for sample in samples] != list(SYMBOLS):
        raise ValueError('Unexpected sample identities')
    files = {}
    for report, raw_files in samples:
        code = report['code']
        if (report.get('schema') != 'terminal-daily-market-candidate-v1'
                or report.get('status') != 'SOURCE_CAPTURED_NOT_ACCEPTED' or report.get('trade_day') != TRADE_DAY
                or report.get('adjustment') != 'none' or report.get('fill_data') is not False
                or report.get('volume_policy') != 'SOURCE_UNCHANGED' or report.get('database_written') is not False
                or report.get('cache_deleted') is not False):
            raise ValueError('Unexpected candidate contract')
        if [p.get('period') for p in report['periods']] != [*INTRADAY, '1d', *LONG]:
            raise ValueError('Unexpected period inventory')
        prefix = code.replace('.','_')+'__'
        expected = {p['file'] for p in report['periods'] if 'file' in p}
        if set(raw_files) != expected:
            raise ValueError('Candidate file inventory differs')
        for item in report['periods']:
            if 'file' in item:
                name = item['file']
                if Path(name).name != name or hashlib.sha256(raw_files[name]).hexdigest() != item['sha256']:
                    raise ValueError('Candidate file changed')
                files[prefix+name] = raw_files[name]
        files[prefix+'manifest.json'] = json.dumps(report,sort_keys=True,ensure_ascii=True,indent=2).encode()
    if sum(map(len,files.values())) > 20*1024*1024:
        raise ValueError('Sample bundle exceeds transfer limit')
    bundle = dict(schema='terminal-daily-class-probe-v1',trade_day=TRADE_DAY,symbols=list(SYMBOLS),
                  adjustment='none',volume_policy='SOURCE_UNCHANGED',database_written=False,cache_deleted=False,
                  files={name:dict(bytes=len(data),sha256=hashlib.sha256(data).hexdigest())
                         for name,data in sorted(files.items())})
    files['bundle.json'] = json.dumps(bundle,sort_keys=True,ensure_ascii=True,indent=2).encode()
    return files


def main():
    import argparse
    import msvcrt
    import tempfile
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--terminal',required=True,type=Path)
    args = parser.parse_args()
    if os.name != 'nt' or socket.gethostname().casefold() != 'xuanling07':
        raise ValueError('Run on approved terminal host')
    repo=Path.cwd()
    history=repo/'artifacts/historical/hikyuu/terminal_market_backfill'/MARKET_SHA
    for code in SYMBOLS:
        verify_finished(history,code)
    for code in SYMBOLS:
        path=history/'symbol_locks'/(code+'.lock')
        if path.is_symlink() or not path.is_file():
            raise ValueError('Completed history symbol lock missing: '+code)
    base=repo/'artifacts/historical/hikyuu/terminal_daily_class_probe'
    base.mkdir(parents=True,exist_ok=True)
    out=Path(tempfile.mkdtemp(prefix='probe_',dir=base))
    from historical.qmt_kline.delivery.windows_daily_sftp_cli import config_from_environment, connect_sftp
    config=config_from_environment(os.environ)
    if posixpath.basename(config.remote_root) != 'qmt_kline':
        raise ValueError('Unexpected SFTP root')
    ssh=sftp=api=None
    try:
        from xtquant import xtdata
        api=xtdata
        verify_connection(api,args.terminal.resolve(strict=True))
        ssh,sftp=connect_sftp(config)
        samples=[]
        for code in SYMBOLS:
            verify_finished(history,code)
            path=history/'symbol_locks'/(code+'.lock')
            with path.open('r+b') as lock:
                lock.seek(0)
                msvcrt.locking(lock.fileno(),msvcrt.LK_NBLCK,1)
                try:
                    verify_finished(history,code)
                    at=datetime.now(timezone(timedelta(hours=8)))
                    report,raw=collect_candidate(api,code,TRADE_DAY,at)
                finally:
                    lock.seek(0)
                    msvcrt.locking(lock.fileno(),msvcrt.LK_UNLCK,1)
            samples.append((report,raw))
            folder=out/code.replace('.','_')
            folder.mkdir()
            for name,data in raw.items():
                (folder/name).write_bytes(data)
            save(folder/'manifest.json',report)
            status_counts={}
            for item in report['periods']:
                status_counts[item['status']]=status_counts.get(item['status'],0)+1
            print(json.dumps(dict(code=code,status_counts=status_counts,
                                  download_failures=sum(x['status']=='REQUEST_FAILED' for x in report['downloads'])),
                             ensure_ascii=True),flush=True)
        files=build_bundle(samples)
        digest=deliver(sftp,config.remote_root,files)
        save(out/'delivery.json',dict(status='DAILY_CLASS_PROBE_UPLOADED_NOT_ACCEPTED',bundle_sha256=digest,
             database_written=False,cache_deleted=False))
        print(json.dumps(dict(status='DAILY_CLASS_PROBE_UPLOADED_NOT_ACCEPTED',bundle_sha256=digest,
                              symbols=list(SYMBOLS),files=len(files),database_written=False,cache_deleted=False,
                              report=str(out/'delivery.json')),ensure_ascii=True),flush=True)
    finally:
        if sftp is not None: sftp.close()
        if ssh is not None: ssh.close()
        if api is not None: api.disconnect()


if __name__ == '__main__':
    main()
