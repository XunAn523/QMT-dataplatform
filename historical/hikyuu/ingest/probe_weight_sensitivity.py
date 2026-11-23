"""Controlled weight-field experiments, restricted to the disposable probe database."""
import json
import math
import os
import subprocess
from urllib.parse import urlsplit

from historical.hikyuu.ingest.terminal_adjustment_check import WORKER


def summarize(rows):
    grouped = {}
    for row in rows:
        key = row['mode'], row['datetime']
        if key in grouped:
            raise ValueError('Duplicate client key')
        grouped[key] = row
    raw = {date: row for (mode, date), row in grouped.items() if mode == 'none'}
    if not raw:
        raise ValueError('Missing unadjusted rows')
    result = {}
    for mode in ('back', 'back_ratio'):
        adjusted = {date: row for (m, date), row in grouped.items() if m == mode}
        if set(adjusted) != set(raw):
            raise ValueError('Adjustment key mismatch')
        differences = []
        for date, row in raw.items():
            for field in ('open', 'high', 'low', 'close'):
                difference = abs(float(adjusted[date][field]) - float(row[field]))
                if not math.isfinite(difference):
                    raise ValueError('Nonfinite result')
                differences.append(difference)
        result[mode] = {'max_price_change': max(differences),
                        'pre_event_ratio': adjusted['2020-07-22 00:00:00']['close'] / raw['2020-07-22 00:00:00']['close'],
                        'post_event_ratio': adjusted['2020-07-24 00:00:00']['close'] / raw['2020-07-24 00:00:00']['close']}
    return result


def run(scratch, payload, client_python, out, owner, expected, compare_client):
    endpoint = urlsplit(scratch.url)
    if scratch.readonly or scratch.user != 'probe' or endpoint.hostname != '127.0.0.1' or endpoint.port in (None, 8123, 9000):
        raise ValueError('Sensitivity experiment requires isolated probe connection')
    base = dict(market='SH', code='600000', date=20200723, countAsGift=0,
                countForSell=0, priceForSell=0, bonus=0, countOfIncreasement=0,
                totalCount=3848.5, freeCount=1000, suogu=0)
    cases = {'zero_action': {}, 'bad_free_count': {'freeCount': 573440.0078637693},
             'orphan_rights_price': {'priceForSell': 4420.000076293945},
             'suogu_058': {'suogu': 0.5799999833106995},
             'suogu_06608': {'suogu': 0.6607999801635742}}
    results = {}
    for name, changes in cases.items():
        directory = out / name
        directory.mkdir()
        os.chown(directory, owner.pw_uid, owner.pw_gid)
        weight = dict(base, **changes)
        # The scratch stkweight table uses Memory. Each fresh process reloads it.
        scratch.query('TRUNCATE TABLE hku_base.stkweight')
        scratch.query('INSERT INTO hku_base.stkweight FORMAT JSONEachRow\n' + json.dumps(weight))
        request = dict(payload, out=str(directory))
        code = WORKER + "\nimport importlib.metadata\nPath(payload['out'],'runtime.json').write_text(json.dumps({'python':sys.executable,'hikyuu':importlib.metadata.version('hikyuu')}))\n"
        worker = subprocess.run(['sudo', '-n', '-H', '-u', 'xuanling', str(client_python), '-c', code],
                                input=json.dumps(request), capture_output=True, text=True, timeout=180)
        (directory / 'client.log').write_text((worker.stdout + worker.stderr).replace(payload['password'], '[REDACTED]'))
        if worker.returncode:
            raise RuntimeError('Sensitivity client failed: ' + name + '; see client.log')
        rows = json.loads((directory / 'client-rows.json').read_text())
        compare_client(expected, [r for r in rows if r['mode'] == 'none'])
        results[name] = dict(weight=weight, runtime=json.loads((directory / 'runtime.json').read_text()),
                             prices=summarize(rows))
        (out / 'sensitivity.json').write_text(json.dumps(results, indent=2))
        print('SENSITIVITY ' + name + ': ' + json.dumps(results[name]['prices']), flush=True)
    return results
