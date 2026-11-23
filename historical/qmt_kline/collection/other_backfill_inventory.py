#coding:gbk
"""Freeze the next historical-backfill universe and QMT listing metadata."""
from __future__ import print_function

import datetime as dt
import hashlib
import json
import os
import re
import time


REPOSITORY_ROOT = r"D:\projects\pro\data-platform"
TASK_ID = "other_stocks_inventory_20260910_v1"
FIXED_START_DATE = "20240307"
FIXED_END_DATE = "20260904"
SECTOR_NAMES = (u"\u6caa\u6df1A\u80a1", u"\u4eac\u5e02A\u80a1")
COMPLETED_SYMBOLS = (
    "920181.BJ", "688525.SH", "920161.BJ", "688449.SH", "920189.BJ",
    "688981.SH", "688126.SH", "600584.SH", "300990.SZ",
)
_SYMBOL = re.compile(r"^[0-9]{6}\.(SH|SZ|BJ)$")
_RAN = False


def _digest_text(values):
    return hashlib.sha256(("\n".join(values) + "\n").encode("ascii")).hexdigest()


def _digest_file(path):
    digest = hashlib.sha256()
    with open(path, "rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _read(path):
    with open(path, "r", encoding="utf-8") as stream:
        return json.load(stream)


def _atomic_json(path, value):
    temporary = path + ".partial"
    with open(temporary, "w", encoding="utf-8") as stream:
        json.dump(value, stream, ensure_ascii=True, sort_keys=True)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temporary, path)


def _freeze_universe(C, root):
    path = os.path.join(root, "universe.json")
    seal = path + ".seal"
    if os.path.exists(path) or os.path.exists(seal):
        if not (os.path.isfile(path) and os.path.isfile(seal)):
            raise ValueError("incomplete frozen universe")
        if _read(seal).get("sha256") != _digest_file(path):
            raise ValueError("frozen universe seal changed")
        saved = _read(path)
        if saved.get("task_id") != TASK_ID:
            raise ValueError("frozen universe task identity changed")
        return saved

    combined = []
    sources = []
    for name in SECTOR_NAMES:
        values = [str(value).strip() for value in (C.get_stock_list_in_sector(name) or [])]
        if not values:
            raise ValueError("configured sector is empty")
        if any(not _SYMBOL.match(value) for value in values):
            raise ValueError("sector returned invalid stock symbol")
        sources.append({"name": name, "count": len(values)})
        combined.extend(values)
    symbols = sorted(set(combined))
    if not symbols:
        raise ValueError("combined universe is empty")
    value = {
        "schema_version": 1, "task_id": TASK_ID,
        "fixed_start_date": FIXED_START_DATE, "fixed_end_date": FIXED_END_DATE,
        "generated_at": dt.datetime.now().isoformat(), "sources": sources,
        "symbol_count": len(symbols), "symbol_sha256": _digest_text(symbols),
        "symbols": symbols,
    }
    _atomic_json(path, value)
    _atomic_json(seal, {"sha256": _digest_file(path)})
    return value


def _instrument_record(C, symbol):
    saved = {}
    try:
        detail = C.get_instrumentdetail(symbol)
        if not isinstance(detail, dict):
            raise ValueError("instrument detail is not dict")
        saved = {key: str(detail.get(key, "")) for key in (
            "ExchangeID", "InstrumentID", "InstrumentName", "OpenDate",
            "CreateDate", "ExpireDate")}
        opened = saved["OpenDate"]
        if len(opened) != 8 or not opened.isdigit():
            raise ValueError("invalid OpenDate")
        parsed = dt.datetime.strptime(opened, "%Y%m%d").date()
        if opened < "19900101" or parsed > dt.date.today():
            raise ValueError("OpenDate outside supported range")
        return {"symbol": symbol, "status": "VERIFIED", "listed_date": opened,
                "metadata": saved}
    except Exception as exc:
        return {"symbol": symbol, "status": "REQUIRES_REVIEW", "error": str(exc),
                "metadata": saved}


def _phase(symbol):
    code = symbol.split(".", 1)[0]
    return "star" if symbol.endswith(".SH") and code.startswith(("688", "689")) else "remaining"


def require_phase_ready(inventory, phase, markets=None, scope_exceptions=()):
    if phase not in ('star', 'remaining'):
        raise ValueError('unknown inventory phase')
    if markets is not None:
        if (not isinstance(markets, (tuple, list)) or not markets or
                any(market not in ('SH', 'SZ', 'BJ') for market in markets) or
                len(markets) != len(set(markets))):
            raise ValueError('invalid phase markets')
        markets = set(markets)
    if inventory.get('status') not in ('INVENTORY_READY', 'INVENTORY_REQUIRES_REVIEW'):
        raise ValueError('reviewed inventory required')
    if inventory.get('missing_completed_symbols'):
        raise ValueError('completed holdings missing from universe')
    if inventory.get('status') == 'INVENTORY_REQUIRES_REVIEW' and not inventory.get('unresolved_metadata'):
        raise ValueError('unexplained inventory review status')
    exceptions = {}
    for item in scope_exceptions:
        if (not isinstance(item, dict) or
                item.get('reason') != 'IPO_ISSUE_AFTER_FIXED_END' or
                not isinstance(item.get('symbol'), str) or
                not _SYMBOL.fullmatch(item['symbol']) or
                not isinstance(item.get('issue_date'), str) or
                len(item['issue_date']) != 8 or not item['issue_date'].isdigit() or
                item['issue_date'] <= inventory.get('fixed_end_date', '') or
                not isinstance(item.get('source_url'), str) or
                not item['source_url'].startswith('https://www.cninfo.com.cn/') or
                _phase(item['symbol']) != phase or
                (markets is not None and item['symbol'][-2:] not in markets) or
                item['symbol'] in exceptions):
            raise ValueError('invalid out-of-range metadata exception')
        try:
            dt.datetime.strptime(item['issue_date'], '%Y%m%d')
        except ValueError:
            raise ValueError('invalid out-of-range issue date')
        exceptions[item['symbol']] = item
    unresolved = {record.get('symbol'): record for record in inventory.get('unresolved_metadata', [])}
    if any(symbol not in unresolved or unresolved[symbol].get('status') != 'REQUIRES_REVIEW'
           for symbol in exceptions):
        raise ValueError('out-of-range exception lacks unresolved inventory record')
    for record in inventory.get('unresolved_metadata', []):
        symbol = record.get('symbol', '')
        if symbol in exceptions:
            continue
        if (not _SYMBOL.fullmatch(symbol) or
                (_phase(symbol) == phase and
                 (markets is None or symbol[-2:] in markets))):
            raise ValueError('unresolved metadata blocks phase: ' + symbol)
    selected = inventory['phases'][phase]
    if not selected or any(not _SYMBOL.fullmatch(item['symbol']) or
                           _phase(item['symbol']) != phase for item in selected):
        raise ValueError('invalid phase membership')
    if markets is not None and not any(item['symbol'][-2:] in markets
                                       for item in selected):
        raise ValueError('selected phase markets are empty')


def build_inventory(C, root):
    os.makedirs(root, exist_ok=True)
    detail_root = os.path.join(root, "instruments")
    os.makedirs(detail_root, exist_ok=True)
    universe = _freeze_universe(C, root)
    records = []
    total = len(universe["symbols"])
    for index, symbol in enumerate(universe["symbols"]):
        marker = os.path.join(detail_root, symbol + ".json")
        if os.path.exists(marker):
            record = _read(marker)
            if record.get("symbol") != symbol:
                raise ValueError("instrument checkpoint identity changed")
        else:
            record = _instrument_record(C, symbol)
            _atomic_json(marker, record)
        # Enrich legacy failures without changing frozen checkpoints or reports.
        if record.get('status') == 'REQUIRES_REVIEW' and 'metadata' not in record:
            evidence_root = os.path.join(root, 'review_evidence')
            os.makedirs(evidence_root, exist_ok=True)
            evidence_path = os.path.join(evidence_root, symbol + '.json')
            if not os.path.exists(evidence_path):
                _atomic_json(evidence_path, {
                    'observed_at': dt.datetime.now().isoformat(),
                    'original_checkpoint_sha256': _digest_file(marker),
                    'observation': _instrument_record(C, symbol),
                })
        records.append(record)
        if (index + 1) % 100 == 0 or index + 1 == total:
            print("[other-backfill-inventory] {}/{}".format(index + 1, total))

    completed = set(COMPLETED_SYMBOLS)
    universe_set = set(universe["symbols"])
    missing_completed = sorted(completed - universe_set)
    phases = {"star": [], "remaining": []}
    unresolved = []
    after_range = []
    for record in records:
        symbol = record["symbol"]
        if record["status"] != "VERIFIED":
            unresolved.append(record)
        elif symbol not in completed:
            item = {"symbol": symbol, "listed_date": record["listed_date"]}
            if record["listed_date"] > FIXED_END_DATE:
                after_range.append(item)
            else:
                phases[_phase(symbol)].append(item)
    for values in phases.values():
        values.sort(key=lambda item: item["symbol"])
    after_range.sort(key=lambda item: item["symbol"])
    status = "INVENTORY_READY" if not unresolved and not missing_completed else "INVENTORY_REQUIRES_REVIEW"
    result = {
        "schema_version": 1, "task_id": TASK_ID, "status": status,
        "fixed_start_date": FIXED_START_DATE, "fixed_end_date": FIXED_END_DATE,
        "universe_sha256": universe["symbol_sha256"],
        "universe_count": universe["symbol_count"],
        "completed_symbols": list(COMPLETED_SYMBOLS),
        "missing_completed_symbols": missing_completed,
        "unresolved_metadata": unresolved, "after_range": after_range,
        "phases": phases,
        "phase_counts": {name: len(values) for name, values in phases.items()},
    }
    path = os.path.join(root, "report.json")
    if os.path.exists(path):
        old = _read(path)
        if old != result:
            raise ValueError("existing inventory report differs; keep frozen evidence")
    else:
        _atomic_json(path, result)
    print("[other-backfill-inventory] STATUS " + status)
    print("[other-backfill-inventory] REPORT " + path)
    return result


def init(C):
    print("[other-backfill-inventory] waiting for after_init; metadata only")


def after_init(C):
    global _RAN
    if _RAN:
        return
    _RAN = True
    root = os.path.join(REPOSITORY_ROOT, "artifacts", "historical", "qmt_kline",
                        "runtime", "other_backfill_inventory", TASK_ID)
    build_inventory(C, root)
