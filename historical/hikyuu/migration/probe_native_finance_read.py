"""Read-only Hikyuu client smoke check for populated finance and weight tables."""
import json
from pathlib import Path
import subprocess
import tempfile

from import_first_daily_batch import durable_json
from import_first_minute_day import MinuteDB
from probe_qmt_920680 import READER
from test_qmt_isolated import BASE, PYTHON


SYMBOLS = (('SH', '600000'), ('SZ', '000001'), ('BJ', '920030'))
MARKER = 'HKU_NATIVE_FINANCE_READ '

WORKER = r'''
import json, sys
from pathlib import Path
import hikyuu as hku

payload = json.load(sys.stdin)
if not hku.is_valid_license():
    raise RuntimeError('Hikyuu license invalid')

def param(values):
    p = hku.Parameter()
    for key, value in values.items():
        p[key] = value
    return p

manager = hku.StockManager.instance()
manager.set_plugin_path(str(Path(hku.__file__).parent / 'plugin'))
conn = param(dict(type='clickhouse', host=payload['host'], port='9000',
                  usr=payload['user'], pwd=payload['password']))
preload = param({name: False for name in
                 'day week month quarter halfyear year min min5 min15 min30 min60 hour2 timeline trans'.split()})
settings = param(dict(tmpdir=payload['out'], datadir=payload['out'],
                      load_history_finance=True, load_stock_weight=True,
                      lazy_preload=False, use_shm_server=False))
symbols = payload['symbols']
manager.init(conn, conn, conn, preload, settings,
             hku.StrategyContext([market.lower() + code for market, code in symbols]))
result = []
for market, code in symbols:
    stock = manager.get_stock(market.lower() + code)
    if stock.code != code:
        raise RuntimeError('Sample stock unavailable: ' + market + code)
    finance = stock.get_finance_info().to_dict()
    history = stock.get_history_finance()
    weights = stock.get_weight()
    result.append(dict(market=market, code=code,
                       finance={str(key): str(value) for key, value in finance.items()},
                       history_rows=len(history), weight_rows=len(weights),
                       weight_dates=[int(str(item.datetime)[:10].replace('-', ''))
                                     for item in weights],
                       history_sample=str(history[0])[:300] if history else None,
                       weight_sample=str(weights[0])[:300] if weights else None))
print('HKU_NATIVE_FINANCE_READ ' + json.dumps(result, ensure_ascii=False), flush=True)
'''


def sql_samples(db):
    result = []
    for market, code in SYMBOLS:
        predicate = f"market='{market}' AND code='{code}'"
        stock = db.rows('SELECT startDate FROM hku_base.stock WHERE ' + predicate)
        if len(stock) != 1:
            raise ValueError('Sample stock directory identity changed: ' + market + code)
        finance = db.rows('SELECT count() AS rows FROM hku_base.stkfinance WHERE ' + predicate)
        finance_dates = db.rows('SELECT updated_date FROM hku_base.stkfinance WHERE '
                                + predicate)
        history = db.rows('SELECT count() AS rows FROM hku_base.historyfinance WHERE ' + predicate)
        weights = db.rows('SELECT count() AS rows FROM hku_base.stkweight WHERE ' + predicate)
        weight_dates = db.rows('SELECT date FROM hku_base.stkweight WHERE '
                               + predicate + ' ORDER BY date')
        result.append(dict(market=market, code=code,
                           stock_start_date=int(stock[0]['startDate']),
                           finance_rows=int(finance[0]['rows']),
                           finance_dates=[int(row['updated_date']) for row in finance_dates],
                           history_rows=int(history[0]['rows']),
                           weight_rows=int(weights[0]['rows']),
                           weight_dates=[int(row['date']) for row in weight_dates]))
    return result


def compare(sql, native):
    if [(r['market'], r['code']) for r in sql] != [(r['market'], r['code']) for r in native]:
        raise ValueError('Native client returned different sample identities')
    if not any(row['finance_rows'] and row['history_rows'] and row['weight_rows'] for row in sql):
        raise ValueError('No sample has all three SQL data categories')
    for expected, actual in zip(sql, native):
        if (expected['finance_rows'] and not actual['finance']
                or expected['history_rows'] and not actual['history_rows']
                or expected['weight_rows'] and not actual['weight_rows']):
            raise ValueError('Native finance/weight access returned empty data for '
                             + expected['market'] + expected['code'])
        if expected['finance_dates'] and int(actual['finance'].get('updated_date', 0)) not in expected['finance_dates']:
            raise ValueError('Native current-finance date differs for '
                             + expected['market'] + expected['code'])
        start = expected['stock_start_date']
        older = sorted(date for date in expected['weight_dates'] if date < start)
        missing = sorted(set(expected['weight_dates']) - set(actual['weight_dates']))
        extra = sorted(set(actual['weight_dates']) - set(expected['weight_dates']))
        if missing or extra or len(actual['weight_dates']) != expected['weight_rows']:
            raise ValueError('Native weight dates differ for ' + expected['market']
                             + expected['code'] + ': missing=' + str(missing)
                             + ', extra=' + str(extra)
                             + ', sql_before_stock_start=' + str(older))


def main():
    if not PYTHON.is_file():
        raise RuntimeError('Run on the Linux server with the activated Hikyuu client')
    auth = json.loads(subprocess.check_output(['sudo', '-n', 'python3', '-c', READER], text=True))
    db = MinuteDB(auth)
    root = BASE / 'native_finance_read'
    root.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='run_', dir=root))
    report = dict(status='STARTED_NO_WRITES', production_writes=False,
                  report_directory=str(output))
    durable_json(output / 'report.json', report)
    try:
        before = sql_samples(db)
        payload = dict(host=db.host, user=auth['usr'], password=auth['pwd'],
                       out=str(output), symbols=SYMBOLS)
        process = subprocess.run([str(PYTHON), '-u', '-c', WORKER], input=json.dumps(payload),
                                 text=True, capture_output=True, timeout=300)
        log = process.stdout + '\n' + process.stderr
        if auth['pwd']:
            log = log.replace(auth['pwd'], '[REDACTED]')
        (output / 'client.log').write_text(log, encoding='utf-8')
        if process.returncode:
            raise RuntimeError('Native client failed; inspect client.log')
        lines = [line[len(MARKER):] for line in process.stdout.splitlines()
                 if line.startswith(MARKER)]
        if len(lines) != 1:
            raise RuntimeError('Missing or duplicate native client result')
        native = json.loads(lines[0])
        report.update(sql_samples=before, native_samples=native)
        report['sql_weight_dates_before_stock_start'] = [
            dict(market=row['market'], code=row['code'], stock_start_date=row['stock_start_date'],
                 dates=[date for date in row['weight_dates'] if date < row['stock_start_date']])
            for row in before]
        compare(before, native)
        if sql_samples(db) != before:
            raise ValueError('SQL sample counts changed during native check')
        report.update(status='NATIVE_FINANCE_READ_VERIFIED_NO_WRITES',
                      sql_samples=before, native_samples=native,
                      verification='Bounded native read smoke; all weight dates compared; SQL full-table audits are separate')
    except Exception as exc:
        report.update(status='NATIVE_FINANCE_READ_STOPPED_NO_WRITES', error=str(exc))
        raise
    finally:
        durable_json(output / 'report.json', report)
        print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)


if __name__ == '__main__':
    main()
