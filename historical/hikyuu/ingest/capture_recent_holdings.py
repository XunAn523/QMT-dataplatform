"""Capture the approved recent holdings window without touching terminal caches."""
import argparse
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import posixpath
import socket
import tempfile

from historical.hikyuu.ingest.collect_terminal_minute_chunk import process
from historical.hikyuu.ingest.collect_terminal_sample import verify_connection
from historical.hikyuu.ingest.inspect_terminal_market_universe import write_remote
from historical.hikyuu.ingest.recent_holdings_contract import FIRST, LAST, SYMBOLS
from historical.hikyuu.ingest.run_terminal_holdings_backfill import deliver, save
from historical.hikyuu.ingest.terminal_minute_chunk_bundle import bundle_files

MARKET_SHA = '579ab228f75c337b973cb603afc7c24ddae45b8b642084ae330772920d722330'


def main():
    import msvcrt
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--terminal', type=Path, required=True)
    args = parser.parse_args()
    if os.name != 'nt' or socket.gethostname().casefold() != 'xuanling07':
        raise ValueError('Run on the approved terminal host')
    terminal = args.terminal.resolve(strict=True)
    root = Path(__file__).resolve().parents[3]/'artifacts/historical/hikyuu'
    market = root/'terminal_market_backfill'/MARKET_SHA
    if not (market/'STOP').is_file():
        raise ValueError('Pause the historical backfill and retain its STOP marker first')
    run = root/'terminal_holdings_recent'/(FIRST + '_' + LAST)
    run.mkdir(parents=True, exist_ok=True)
    from historical.qmt_kline.delivery.windows_daily_sftp_cli import config_from_environment, connect_sftp
    config = config_from_environment(os.environ)
    if posixpath.basename(config.remote_root) != 'qmt_kline':
        raise ValueError('Unexpected SFTP root')
    ssh = sftp = api = None
    with ExitStack() as stack:
        paths = [market/'runner.lock'] + sorted((market/'symbol_locks').glob('*.lock'))
        if not paths[0].is_file():
            raise ValueError('Historical backfill lock missing')
        for path in paths:
            stream = stack.enter_context(path.open('a+b'))
            stream.seek(0)
            msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
            stack.callback(msvcrt.locking, stream.fileno(), msvcrt.LK_UNLCK, 1)
        if not (market/'STOP').is_file():
            raise ValueError('STOP marker changed')
        try:
            from xtquant import xtdata
            api = xtdata
            verify_connection(api, terminal)
            ssh, sftp = connect_sftp(config)
            entries = []
            for index, code in enumerate(sorted(SYMBOLS), 1):
                if not (market/'STOP').is_file():
                    raise ValueError('Historical backfill STOP marker changed')
                output = Path(tempfile.mkdtemp(prefix=code.replace('.', '_') + '_', dir=run))
                captured = process(api, code, FIRST, LAST, output, holdings_recent=True)
                save(output/'manifest.json', captured)
                if captured['candidate']['encoding_loss_rows']:
                    entry = dict(code=code, status='ENCODING_LOSS_REVIEW', rows=captured['source_rows'])
                elif not captured['source_rows']:
                    entry = dict(code=code, status='EMPTY_SOURCE_UNRESOLVED', rows=0)
                else:
                    files = bundle_files(output/'manifest.json')
                    sha = deliver(sftp, config.remote_root, files)
                    entry = dict(code=code, status='DELIVERED', rows=captured['source_rows'], sha256=sha)
                entries.append(entry)
                if index % 5 == 0 or index == len(SYMBOLS):
                    print(json.dumps(dict(status='CAPTURE_PROGRESS', completed=index, total=len(SYMBOLS))), flush=True)
            plan = dict(schema='holdings-recent-20261103-v1', first=FIRST, last=LAST, period='1m',
                        adjustment='none', fill_data=False, volume_policy='SOURCE_UNCHANGED', entries=entries)
            payload = json.dumps(plan, ensure_ascii=True, sort_keys=True, separators=(',', ':')).encode()
            digest = hashlib.sha256(payload).hexdigest()
            path = posixpath.join(posixpath.dirname(config.remote_root), 'hikyuu_terminal_samples',
                                  'holdings-recent-' + digest + '.json')
            write_remote(sftp, path, payload)
            (run/('plan-' + digest + '.json')).write_bytes(payload)
            print(json.dumps(dict(status='RECENT_HOLDINGS_CAPTURED_NOT_IMPORTED', plan_sha256=digest,
                                  securities=len(entries), delivered=sum(e['status']=='DELIVERED' for e in entries),
                                  empty=sum(e['status']=='EMPTY_SOURCE_UNRESOLVED' for e in entries),
                                  review=sum(e['status']=='ENCODING_LOSS_REVIEW' for e in entries),
                                  production_writes=False, cache_deleted=False), ensure_ascii=True), flush=True)
        finally:
            if sftp is not None:
                sftp.close()
            if ssh is not None:
                ssh.close()
            if api is not None:
                api.disconnect()


if __name__ == '__main__':
    main()
