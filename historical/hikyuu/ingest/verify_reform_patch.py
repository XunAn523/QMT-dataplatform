"""Rehearse two evidence-backed suogu corrections in an isolated database only."""
import csv
import hashlib
import io
import json
import math
import os
import subprocess
from urllib.parse import urlsplit

from historical.hikyuu.ingest.collect_terminal_adjustment import CASES
from historical.hikyuu.ingest.prepare_terminal_sample import convert, PRICES
from historical.hikyuu.ingest.upload_terminal_sample import adjustment_files
from historical.hikyuu.ingest.terminal_adjustment_check import WORKER


def load_reform(folder, digest, case):
    symbol, event, windows = CASES[case]
    payload = (folder / 'bundle.json').read_bytes()
    if hashlib.sha256(payload).hexdigest() != digest:
        raise ValueError('Reform bundle hash mismatch')
    path = folder / 'adjustment-manifest.json'
    data = path.read_bytes()
    manifest = json.loads(data)
    if (manifest.get('symbol'), manifest.get('event_date'), manifest.get('status')) != (
            symbol, event, 'ADJUSTMENT_EVIDENCE_CAPTURED_NOT_ACCEPTED'):
        raise ValueError('Wrong reform sample identity/status')
    files = adjustment_files(path, data, manifest)
    if files['bundle.json'] != payload:
        raise ValueError('Reform manifest binding mismatch')
    frames = {name[:-4]: list(csv.DictReader(io.StringIO(value.decode('utf-8-sig'))))
              for name, value in files.items() if name.endswith('.csv')}
    raw = frames['wide-none']
    dates = [r['source_index'] for r in raw]
    start, end = windows['wide']
    if not dates or len(dates) > 400 or dates != sorted(set(dates)) or any(not start <= d <= end for d in dates):
        raise ValueError('Invalid reform dates/count')
    if event not in dates or not dates[0] < event < dates[-1]:
        raise ValueError('Missing event anchors')
    for mode in ('none', 'back', 'back_ratio'):
        wide = frames['wide-' + mode]
        if [r['source_index'] for r in wide] != dates:
            raise ValueError('Mode date mismatch')
        if any(not math.isfinite(float(r[k])) for r in wide for k in PRICES):
            raise ValueError('Nonfinite price')
        a, b = windows['short']
        if frames['short-' + mode] != [r for r in wide if a <= r['source_index'] <= b]:
            raise ValueError('Overlapping windows differ')
    if frames['dividends-before'] != frames['dividends-after']:
        raise ValueError('Dividend snapshot changed')
    rows = [convert(r, symbol, '1d', r['source_index'])[0] for r in raw]
    return dict(code=symbol, day=dates[0], last_day=dates[-1], event=event), {'day_k': rows}, frames


def patch_weights(weights, symbol, event):
    code, market = symbol.split('.')
    matches = [i for i, r in enumerate(weights) if (r['market'], r['code'], int(r['date'])) == (market, code, int(event))]
    if len(matches) != 1:
        raise ValueError('Expected exactly one target weight')
    index = matches[0]
    row = weights[index]
    known = {('600894.SH', '20060417'): .6607999801635742,
             ('000523.SZ', '20051230'): .5799999833106995}
    if (symbol, event) not in known or abs(float(row['suogu']) - known[symbol, event]) > 1e-12:
        raise ValueError('Target suogu differs from reviewed value')
    if any(float(row[k]) != 0 for k in ('countAsGift', 'countForSell', 'priceForSell', 'bonus', 'countOfIncreasement')):
        raise ValueError('Unexpected mixed action at target')
    result = [dict(r) for r in weights]
    result[index]['suogu'] = 0
    return result, dict(before=row, after=result[index], changed_fields=['suogu'])


def compare_event(frames, client, event):
    raw = {r['source_index']: r for r in frames['wide-none']}
    previous = max(d for d in raw if d < event)
    # Use the nearest pre-event bar with a price range to identify affine baseline.
    anchor = next((d for d in sorted(raw, reverse=True) if d < event and
                   float(raw[d]['high']) > float(raw[d]['low'])), None)
    if anchor is None:
        raise ValueError('No nonflat pre-event baseline bar')
    result = {}
    for mode in ('back', 'back_ratio'):
        terminal = {r['source_index']: r for r in frames['wide-' + mode]}
        selected = [r for r in client if r['mode'] == mode]
        native = {r['datetime'][:10].replace('-', ''): r for r in selected}
        if len(native) != len(selected) or set(native) != set(raw):
            raise ValueError('Native keys mismatch')
        normalized = {}
        for label, series in (('terminal', terminal), ('hikyuu', native)):
            if mode == 'back':
                slope = (float(series[anchor]['high']) - float(series[anchor]['low'])) / (float(raw[anchor]['high']) - float(raw[anchor]['low']))
                offset = float(series[anchor]['close']) - slope * float(raw[anchor]['close'])
            else:
                slope = float(series[previous]['close']) / float(raw[previous]['close'])
                offset = 0
            if not math.isfinite(slope) or slope <= 0:
                raise ValueError('Invalid baseline')
            normalized[label] = {(d, k): (float(series[d][k]) - offset) / slope
                                 for d in raw if d >= anchor for k in PRICES}
            if any(not math.isfinite(v) for v in normalized[label].values()):
                raise ValueError('Nonfinite normalized price')
            pre_error = max(abs(normalized[label][d, k] - float(raw[d][k]))
                            for d in raw if anchor <= d < event for k in PRICES)
            if pre_error > 1e-6:
                raise ValueError('Pre-event baseline is not stable')
        error = max(abs(normalized['terminal'][d, k] - normalized['hikyuu'][d, k])
                    for d in raw if d >= event for k in PRICES)
        result[mode] = {'max_post_event_normalized_difference': error,
                       'terminal_event_ratio': normalized['terminal'][event, 'close'] / float(raw[event]['close']),
                       'hikyuu_event_ratio': normalized['hikyuu'][event, 'close'] / float(raw[event]['close'])}
    return result


def rehearse(scratch, payload, python, out, owner, weights, frames, original, bundle, expected, compare_client):
    endpoint = urlsplit(scratch.url)
    if scratch.readonly or scratch.user != 'probe' or endpoint.hostname != '127.0.0.1' or endpoint.port in (None, 8123, 9000):
        raise ValueError('Rehearsal requires isolated probe connection')
    patched, change = patch_weights(weights, bundle['code'], bundle['event'])
    (out / 'proposed-weight-change.json').write_text(json.dumps(change, indent=2))
    before = compare_event(frames, original, bundle['event'])
    directory = out / 'patched'
    directory.mkdir()
    os.chown(directory, owner.pw_uid, owner.pw_gid)
    scratch.query('TRUNCATE TABLE hku_base.stkweight')
    scratch.query('INSERT INTO hku_base.stkweight FORMAT JSONEachRow\n' + '\n'.join(json.dumps(r) for r in patched))
    readback = scratch.rows('SELECT * FROM hku_base.stkweight ORDER BY date')
    if readback != patched:
        raise ValueError('Patched weight readback differs')
    request = dict(payload, out=str(directory))
    worker = subprocess.run(['sudo', '-n', '-H', '-u', 'xuanling', str(python), '-c', WORKER],
                            input=json.dumps(request), capture_output=True, text=True, timeout=180)
    (directory / 'client.log').write_text((worker.stdout + worker.stderr).replace(payload['password'], '[REDACTED]'))
    if worker.returncode:
        raise RuntimeError('Patched client failed; see patched/client.log')
    actual = json.loads((directory / 'client-rows.json').read_text())
    compare_client(expected, [r for r in actual if r['mode'] == 'none'])
    after = compare_event(frames, actual, bundle['event'])
    report = dict(before=before, after=after, change=change, raw_roundtrip_passed=True,
                  other_weight_fields_preserved=True,
                  patched_event_matches=all(r['max_post_event_normalized_difference'] <= 1e-6 for r in after.values()))
    print('REFORM_BEFORE:', json.dumps(before), flush=True)
    print('REFORM_AFTER:', json.dumps(after), flush=True)
    return report
