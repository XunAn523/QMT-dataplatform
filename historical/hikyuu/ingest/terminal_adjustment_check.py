"""Bounded adjustment evidence helpers; no production writes."""
import csv
import hashlib
import io
import json
import math

from historical.hikyuu.ingest.prepare_terminal_sample import convert, PRICES
from historical.hikyuu.ingest.upload_terminal_sample import adjustment_files


def load_adjustment(folder, digest):
    payload = (folder / 'bundle.json').read_bytes()
    if hashlib.sha256(payload).hexdigest() != digest:
        raise ValueError('Adjustment bundle hash mismatch')
    manifest_path = folder / 'adjustment-manifest.json'
    raw = manifest_path.read_bytes()
    manifest = json.loads(raw)
    if manifest.get('symbol') != '600000.SH' or manifest.get('event_date') != '20200723':
        raise ValueError('This verifier only supports the Pudong sample; use a separate reform comparison')
    if manifest['status'] != 'ADJUSTMENT_EVIDENCE_CAPTURED_NOT_ACCEPTED':
        raise ValueError('Incomplete adjustment capture')
    rebuilt = adjustment_files(manifest_path, raw, manifest)
    if rebuilt['bundle.json'] != payload:
        raise ValueError('Adjustment bundle/source binding mismatch')
    frames = {name[:-4]: list(csv.DictReader(io.StringIO(data.decode('utf-8-sig'))))
              for name, data in rebuilt.items() if name.endswith('.csv')}
    reference = frames['wide-none']
    dates = [r['source_index'] for r in reference]
    full_history = manifest.get('full_history_requested') is True
    start = '19991110' if full_history else '20200701'
    if not dates or len(dates) > (6000 if full_history else 40) or dates != sorted(set(dates)):
        raise ValueError('Invalid daily keys/count')
    if full_history and dates[0] != start:
        raise ValueError('Missing listing-date anchor')
    if any(not start <= day <= '20200807' for day in dates):
        raise ValueError('Daily date outside bounded window')
    if not {'20200722', '20200723', '20200724'}.issubset(dates):
        raise ValueError('Missing event anchors')
    for mode in ('none', 'back', 'back_ratio'):
        wide = frames['wide-' + mode]
        if [r['source_index'] for r in wide] != dates:
            raise ValueError('Mode key mismatch')
        if any(not math.isfinite(float(r[k])) for r in wide for k in PRICES):
            raise ValueError('Nonfinite adjusted price')
        short = frames['short-' + mode]
        if short != [r for r in wide if '20200720' <= r['source_index'] <= '20200731']:
            raise ValueError('Overlapping query windows differ')
    if frames['dividends-before'] != frames['dividends-after']:
        raise ValueError('Dividend snapshot changed')
    rows = [convert(r, '600000.SH', '1d', r['source_index'])[0] for r in reference]
    return {'code': '600000.SH', 'day': dates[0], 'full_history': full_history}, {'day_k': rows}, frames


def compare_history(frames, client):
    """Report absolute differences; thresholds are diagnostics, not acceptance rules."""
    result = {}
    for mode in ('back', 'back_ratio'):
        terminal = {r['source_index']: r for r in frames['wide-' + mode]}
        selected = [r for r in client if r.get('mode') == mode]
        native = {r['datetime'][:10].replace('-', ''): r for r in selected}
        if len(selected) != len(native) or set(native) != set(terminal):
            raise ValueError('Historical native date keys mismatch')
        differences = []
        for day in sorted(terminal):
            for field in PRICES:
                left, right = float(terminal[day][field]), float(native[day][field])
                if not math.isfinite(left) or not math.isfinite(right):
                    raise ValueError('Nonfinite historical adjusted price')
                differences.append(dict(date=day, field=field, terminal=left,
                                        hikyuu=right, abs_error=abs(left - right)))
        worst = max(differences, key=lambda r: r['abs_error'])
        result[mode] = {'rows': len(native), 'worst': worst}
        for threshold, label in ((1e-6, 'over_1e_6'), (.01, 'over_1cent')):
            mismatches = [r for r in differences if r['abs_error'] > threshold]
            result[mode][label] = {'rows': len({r['date'] for r in mismatches}),
                                   'first': mismatches[0] if mismatches else None}
    return result


def compare_adjustments(frames, client, weights):
    events = [r for r in weights if 20200701 <= int(r['date']) <= 20200807
              and any(float(r[k]) != 0 for k in
                      ('countAsGift', 'countForSell', 'bonus', 'countOfIncreasement', 'suogu'))]
    if len(events) != 1 or int(events[0]['date']) != 20200723:
        raise ValueError('Unexpected price-changing events in local window')
    event = events[0]
    if any(float(event[k]) != 0 for k in ('countAsGift', 'countForSell', 'countOfIncreasement', 'suogu')):
        raise ValueError('This probe requires a cash-only event')
    # Existing official weight encoding: bonus / 1000 gives cash per ten shares.
    cash = float(event['bonus']) / 10000
    terminal_event = [r for r in frames['dividends-before'] if r['source_index'] == '20200723']
    if len(terminal_event) != 1 or not math.isclose(float(terminal_event[0]['interest']), cash, abs_tol=1e-9):
        raise ValueError('Terminal/official cash event mismatch')
    raw = {r['source_index']: r for r in frames['wide-none'] if r['source_index'] >= '20200701'}
    previous = float(raw['20200722']['close'])
    factor = previous / (previous - cash)
    result = {'cash_per_share': cash, 'event_ratio_exact': factor,
              'terminal_dr': terminal_event[0].get('dr'), 'modes': {}}
    for mode in ('back', 'back_ratio'):
        terminal = {r['source_index']: r for r in frames['wide-' + mode]}
        selected = [r for r in client if r.get('mode') == mode and r['datetime'][:10].replace('-', '') >= '20200701']
        native = {r['datetime'][:10].replace('-', ''): r for r in selected}
        if len(selected) != len(native) or len(native) != len(raw) or set(native) != set(raw):
            raise ValueError('Native adjustment date keys mismatch')
        errors = {}
        # Normalize each source's pre-event affine/multiplicative baseline;
        # this checks event mechanics without claiming full-history equivalence.
        for label, series in (('terminal', terminal), ('hikyuu', native)):
            anchor, anchor_raw = series['20200722'], raw['20200722']
            if mode == 'back':
                slope = (float(anchor['high']) - float(anchor['low'])) / (float(anchor_raw['high']) - float(anchor_raw['low']))
                offset = float(anchor['close']) - slope * float(anchor_raw['close'])
            else:
                slope = float(anchor['close']) / previous
                offset = 0.0
            if not math.isfinite(slope) or slope <= 0:
                raise ValueError('Invalid adjustment baseline')
            maximum = 0.0
            for day, row in raw.items():
                for key in PRICES:
                    value = float(row[key])
                    wanted = value if day < '20200723' else (value + cash if mode == 'back' else value * factor)
                    normalized = (float(series[day][key]) - offset) / slope
                    if not math.isfinite(normalized):
                        raise ValueError('Nonfinite native adjustment result')
                    maximum = max(maximum, abs(normalized - wanted))
            errors[label] = {'baseline_slope': slope, 'baseline_offset': offset,
                             'max_normalized_price_error': maximum}
        errors['max_absolute_terminal_native_difference'] = max(
            abs(float(terminal[d][k]) - float(native[d][k])) for d in raw for k in PRICES)
        result['modes'][mode] = errors
    return result


WORKER = r'''
import json, sys
from pathlib import Path
payload=json.load(sys.stdin)
import hikyuu as hku
def param(values):
    p=hku.Parameter()
    for k,v in values.items(): p[k]=v
    return p
if not hku.is_valid_license(): raise RuntimeError('Current user license invalid')
sm=hku.StockManager.instance()
sm.set_plugin_path(str(Path(hku.__file__).parent/'plugin'))
conn=param(dict(type='clickhouse',host='127.0.0.1',port=str(payload['port']),usr='probe',pwd=payload['password']))
preload=param({k:False for k in 'day week month quarter halfyear year min min5 min15 min30 min60 hour2 timeline trans'.split()})
settings=param(dict(tmpdir=payload['out'],datadir=payload['out'],load_history_finance=False,load_stock_weight=True,lazy_preload=False,use_shm_server=False))
market,code=payload.get('symbols',[['SH','600000']])[0]
symbol=market.lower()+code
sm.init(conn,conn,conn,preload,settings,hku.StrategyContext([symbol]))
stock=sm.get_stock(symbol)
if stock.code != code: raise RuntimeError('Missing sample stock')
rows=[]
for mode,recover in [('none',hku.Query.NO_RECOVER),('back',hku.Query.BACKWARD),('back_ratio',hku.Query.EQUAL_BACKWARD)]:
    q=hku.Query(hku.Datetime(payload['start']),hku.Datetime(payload.get('adjustment_end',202008080000)),hku.Query.DAY,recover)
    for r in stock.get_kdata(q):
        rows.append(dict(mode=mode,table='day_k',market=market,code=code,datetime=str(r.datetime),open=r.open,high=r.high,low=r.low,close=r.close,amount=r.amount,volume=r.volume))
Path(payload['out'],'client-rows.json').write_text(json.dumps(rows,indent=2))
print('CLIENT_READ_ROWS',len(rows),flush=True)
'''
