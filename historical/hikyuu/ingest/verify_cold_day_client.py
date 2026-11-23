"""Compare cold-copy SQL samples with the unswitched Hikyuu production client."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / 'historical/hikyuu/migration'))
from hikyuu_daily_incremental import auth_and_db, durable_json
from test_qmt_isolated import PYTHON, WORKER, compare_client
from historical.hikyuu.ingest.copy_day_k_to_cold import one_table

SYMBOLS = [('BJ', '920029'), ('SH', '600519'), ('SZ', '000333')]
DATE = '2026-10-27'
FIELDS = ('date', 'open', 'high', 'low', 'close', 'amount', 'volume')


def sample(db, table):
    if table not in ('day_k', 'day_k_cold_copy_20261102'):
        raise ValueError('Unexpected source table')
    predicate = ' OR '.join("(market='" + market + "' AND code='" + code + "')"
                            for market, code in SYMBOLS)
    rows = db.rows("SELECT market,code,toUnixTimestamp(date) AS date,open,high,low,close,amount,volume "
                   "FROM hku_data." + table + " WHERE (" + predicate + ") "
                   "AND date>=toDateTime('2026-10-27 00:00:00') "
                   "AND date<toDateTime('2026-10-28 00:00:00') ORDER BY market,code,date")
    for row in rows:
        for field in FIELDS:
            row[field] = int(row[field])
    if len(rows) != len(SYMBOLS) or {(r['market'], r['code']) for r in rows} != set(SYMBOLS):
        raise ValueError('Missing or duplicate source sample')
    return rows


def check_samples(original, copied):
    if original != copied:
        raise ValueError('Cold-copy sample differs from production')


def main():
    if os.name != 'posix' or os.geteuid() != 0:
        raise ValueError('Run on Linux as root')
    import pwd
    state_path = ROOT / 'artifacts/historical/hikyuu/storage_migration_inventory/day_k_cold_copy_20261102/state.json'
    state = json.loads(state_path.read_text(encoding='utf-8'))
    if (state.get('status') != 'COLD_DAY_COPY_FINGERPRINT_VERIFIED'
            or state.get('switched') is not False or state.get('deleted') is not False):
        raise ValueError('Unexpected cold-copy state')
    auth, db = auth_and_db()
    source = one_table(db, 'day_k')
    copy = one_table(db, 'day_k_cold_copy_20261102')
    if str(source['uuid']) != str(state['source']['uuid']) or str(copy['uuid']) != str(state['copy_uuid']):
        raise ValueError('Source or copy table identity changed')
    source_before = sample(db, 'day_k')
    copy_before = sample(db, 'day_k_cold_copy_20261102')
    check_samples(source_before, copy_before)
    base = ROOT / 'artifacts/historical/hikyuu/terminal_acceptance/cold_day_client'
    base.mkdir(parents=True, exist_ok=True)
    out = Path(tempfile.mkdtemp(prefix='sample_', dir=base))
    owner = pwd.getpwnam('xuanling')
    os.chown(out, owner.pw_uid, owner.pw_gid)
    payload = dict(host='127.0.0.1', port=9000, user=auth['usr'], password=auth['pwd'],
                   out=str(out), symbols=[list(x) for x in SYMBOLS], tables=['day_k'],
                   start=202610270000, end=202610280000)
    result = subprocess.run(['sudo', '-n', '-H', '-u', 'xuanling', str(PYTHON), '-c', WORKER],
                            input=json.dumps(payload), capture_output=True, text=True, timeout=300)
    log = result.stdout + result.stderr
    if auth['pwd']:
        log = log.replace(auth['pwd'], '[REDACTED]')
    (out / 'client.log').write_text(log, encoding='utf-8')
    if result.returncode:
        raise ValueError('Hikyuu client failed; inspect client.log in ' + str(out))
    actual = json.loads((out / 'client-rows.json').read_text(encoding='utf-8'))
    compare_client({'day_k': copy_before}, actual)
    check_samples(source_before, sample(db, 'day_k'))
    check_samples(copy_before, sample(db, 'day_k_cold_copy_20261102'))
    if (str(one_table(db, 'day_k')['uuid']) != str(source['uuid'])
            or str(one_table(db, 'day_k_cold_copy_20261102')['uuid']) != str(copy['uuid'])):
        raise ValueError('Table identity changed during sample')
    report = dict(status='COLD_DAY_SAMPLE_MATCHES_PRODUCTION_CLIENT', production_writes=False,
                  source_uuid=source['uuid'], copy_uuid=copy['uuid'], date=DATE, rows=len(actual),
                  symbols=[m + '.' + c for m, c in SYMBOLS], switched=False, deleted=False,
                  limitations=['Hikyuu read the existing production table; cold copy was read through SQL',
                               'Client access after an actual exchange remains unverified'])
    durable_json(out / 'report.json', report)
    print(json.dumps(dict(report, report=str(out / 'report.json')), ensure_ascii=False), flush=True)


if __name__ == '__main__':
    main()
