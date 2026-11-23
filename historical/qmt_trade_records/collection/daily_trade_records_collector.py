#coding:gbk
"""Production QMT built-in Python collector for daily orders and trades."""
from __future__ import print_function

import csv
import datetime as dt
import decimal
import hashlib
import io
import json
import math
import numbers
import os
import shutil
import uuid


PRODUCTION_ENABLED = False
ACCEPTANCE_SMOKE = False
OUTPUT_ROOT = r"D:\projects\pro\data-platform\artifacts\historical\qmt_trade_records\runtime\source"
STATE_ROOT = r"D:\projects\pro\data-platform\artifacts\historical\qmt_trade_records\runtime\state"
ACCEPTANCE_OUTPUT_ROOT = r"D:\projects\pro\data-platform\artifacts\historical\qmt_trade_records\evidence\acceptance_smoke\source"
ACCEPTANCE_STATE_ROOT = r"D:\projects\pro\data-platform\artifacts\historical\qmt_trade_records\evidence\acceptance_smoke\state"
CONTRACT = "qmt_trade_records_source_v1"
ACCOUNT_TYPES = ("FUTURE", "STOCK", "CREDIT", "HUGANGTONG",
                 "SHENGANGTONG", "STOCK_OPTION")
ORDER_COLUMNS = (
    "account_id", "account_type", "trade_date", "exchange_id",
    "instrument_id", "order_sys_id", "order_ref", "order_time",
    "order_status", "order_submit_status", "direction", "offset_flag",
    "price_type", "limit_price", "volume_original", "volume_traded",
    "volume_remaining", "traded_price", "trade_amount", "cancel_amount",
    "error_id", "error_message", "cancel_info", "remark", "raw_json",
)
TRADE_COLUMNS = (
    "account_id", "account_type", "trade_date", "exchange_id",
    "instrument_id", "trade_id", "order_sys_id", "order_ref",
    "trade_time", "direction", "offset_flag", "price_type", "price",
    "volume", "trade_amount", "commission", "remark", "raw_json",
)


def init(C):
    if PRODUCTION_ENABLED and ACCEPTANCE_SMOKE:
        raise RuntimeError("production and acceptance smoke cannot both be enabled")
    if not PRODUCTION_ENABLED and not ACCEPTANCE_SMOKE:
        return None
    C.set_account(_injected("account"))
    if ACCEPTANCE_SMOKE:
        return None
    now = dt.datetime.now()
    C.schedule_run(daily_schedule_callback, _next_at(now, 15, 30), -1,
                   dt.timedelta(days=1), "qmt_trade_records_1530")
    C.schedule_run(daily_schedule_callback, _next_at(now, 16, 0), -1,
                   dt.timedelta(days=1), "qmt_trade_records_1600_retry")
    return None


def after_init(C):
    if ACCEPTANCE_SMOKE:
        return _run_and_report(
            "ACCEPTANCE_SMOKE",
            lambda: collect_daily(
                get_trade_detail_data,
                _injected("account"),
                _injected("accountType"),
                ACCEPTANCE_OUTPUT_ROOT,
                ACCEPTANCE_STATE_ROOT,
                now=dt.datetime.now(),
                acceptance_smoke=True,
            ),
        )
    if not PRODUCTION_ENABLED:
        print("QMT_TRADE_RECORDS_COLLECTOR_DISABLED")
        return None
    now = dt.datetime.now()
    print("QMT_TRADE_RECORDS_PRODUCTION_STARTED account_id={} "
          "collection_time=15:30 retry_time=16:00".format(_injected("account")))
    if (now.hour, now.minute) >= (15, 30):
        return daily_schedule_callback(C, now)
    return None


def handlebar(C):
    return None


def daily_schedule_callback(C, now=None):
    return _run_and_report(
        "PRODUCTION",
        lambda: collect_daily(
            get_trade_detail_data,
            _injected("account"),
            _injected("accountType"),
            OUTPUT_ROOT,
            STATE_ROOT,
            now=now,
        ),
    )


def _run_and_report(mode, action):
    try:
        result = action()
    except Exception as exc:
        print("QMT_TRADE_RECORDS_{}_FAILED error_type={} error={}".format(
            mode, type(exc).__name__, exc))
        raise
    print("QMT_TRADE_RECORDS_{}_COMPLETE status={} trade_date={} orders={} "
          "trades={} path={}".format(
              mode,
              result.get("status", "UNKNOWN"),
              result.get("trade_date", ""),
              result.get("orders", ""),
              result.get("trades", ""),
              result.get("path", ""),
          ))
    return result


def collect_daily(query, account_id, account_type, output_root, state_root,
                  now=None, acceptance_smoke=False):
    current = now or dt.datetime.now()
    account_id = _account_id(account_id)
    account_type = _required_text(account_type, "accountType").upper()
    if account_type not in ACCOUNT_TYPES:
        raise ValueError("accountType is unsupported")
    local_date = current.strftime("%Y%m%d")
    ledger_path = _ledger_path(state_root, account_id)
    ledger = _read_ledger(ledger_path, account_id)
    if ledger.get("last_success_trade_date") == local_date:
        existing = _recover_completed(output_root, account_id, local_date)
        if existing is None:
            raise ValueError("ledger claims success but completed source run is missing")
        return {"status": "ALREADY_SUCCESS", "account_id": account_id,
                "trade_date": local_date, "run_id": existing["run_id"],
                "path": existing["path"], "orders": existing["orders"],
                "trades": existing["trades"]}
    recovered = _recover_completed(output_root, account_id, local_date)
    if recovered is not None:
        ledger["last_success_trade_date"] = local_date
        ledger["last_run_id"] = recovered["run_id"]
        ledger["last_manifest_sha256"] = recovered["manifest_sha256"]
        ledger["updated_at"] = current.astimezone().isoformat()
        _atomic_json(ledger_path, ledger)
        return {"status": "ALREADY_SUCCESS", "account_id": account_id,
                "trade_date": local_date, "recovered_ledger": True,
                "run_id": recovered["run_id"]}

    account_values = query(account_id, account_type, "ACCOUNT")
    if account_values is None:
        raise RuntimeError("ACCOUNT query returned None")
    account_values = list(account_values)
    if len(account_values) != 1:
        raise RuntimeError("ACCOUNT query must return exactly one account")
    account_raw = _object_record(account_values[0])
    if _required_text(account_raw.get("m_strAccountID"),
                      "ACCOUNT.m_strAccountID") != account_id:
        raise RuntimeError("ACCOUNT query identity does not match injected account")
    trade_date = _date8(account_raw.get("m_strTradingDate"),
                        "ACCOUNT.m_strTradingDate")
    if trade_date != local_date:
        return {"status": "NOT_CURRENT_TRADING_DATE", "account_id": account_id,
                "qmt_trade_date": trade_date, "local_date": local_date}

    orders_raw = query(account_id, account_type, "ORDER")
    trades_raw = query(account_id, account_type, "DEAL")
    if orders_raw is None or trades_raw is None:
        raise RuntimeError("ORDER or DEAL query returned None")
    orders_raw = [_object_record(value) for value in list(orders_raw)]
    trades_raw = [_object_record(value) for value in list(trades_raw)]
    orders = [_order_row(value, account_id, account_type, trade_date)
              for value in orders_raw]
    trades = [_trade_row(value, account_id, account_type, trade_date)
              for value in trades_raw]
    orders.sort(key=lambda row: tuple(row[name] for name in
                                      ("exchange_id", "order_sys_id")))
    trades.sort(key=lambda row: tuple(row[name] for name in
                                      ("exchange_id", "trade_id")))
    _unique(orders, ("account_id", "trade_date", "exchange_id",
                     "order_sys_id"), "order")
    _unique(trades, ("account_id", "trade_date", "exchange_id", "trade_id"),
            "trade")

    prefix = "acceptance_trade_records" if acceptance_smoke else "trade_records"
    run_id = "{}_{}_{}_{}".format(
        prefix, trade_date, current.strftime("%Y%m%dT%H%M%S"),
        uuid.uuid4().hex[:8])
    account_root = os.path.join(os.path.abspath(output_root),
                                "account_id=" + account_id)
    staging = os.path.join(account_root, "staging", run_id)
    completed = os.path.join(account_root, "completed",
                             "trade_date=" + trade_date, run_id)
    os.makedirs(staging)
    try:
        order_path = os.path.join(staging, "orders.csv")
        trade_path = os.path.join(staging, "trades.csv")
        _write_csv(order_path, ORDER_COLUMNS, orders)
        _write_csv(trade_path, TRADE_COLUMNS, trades)
        collected_at = current.astimezone().isoformat()
        manifest = {
            "schema_version": 1,
            "contract": CONTRACT,
            "run_id": run_id,
            "account_id": account_id,
            "account_type": account_type,
            "acceptance_smoke": bool(acceptance_smoke),
            "trade_date": trade_date,
            "collected_at": collected_at,
            "account_status": str(account_raw.get("m_strStatus", "")),
            "files": {
                "orders": _file_entry(order_path, ORDER_COLUMNS, orders_raw,
                                      len(orders)),
                "trades": _file_entry(trade_path, TRADE_COLUMNS, trades_raw,
                                      len(trades)),
            },
            "aggregates": {
                "order_original_volume": _sum(orders, "volume_original"),
                "order_traded_volume": _sum(orders, "volume_traded"),
                "trade_volume": _sum(trades, "volume"),
                "trade_amount": _sum(trades, "trade_amount"),
            },
        }
        manifest_path = os.path.join(staging, "manifest.json")
        _write_json(manifest_path, manifest)
        manifest_sha = _sha256(manifest_path)
        _write_bytes(os.path.join(staging, "manifest.sha256"),
                     (manifest_sha + "\n").encode("ascii"))
        parent = os.path.dirname(completed)
        if not os.path.isdir(parent):
            os.makedirs(parent)
        os.replace(staging, completed)
        _write_bytes(os.path.join(completed, "SUCCESS"), b"\n")
    except Exception:
        failed = os.path.join(account_root, "failed", "trade_date=" + trade_date,
                              run_id)
        if os.path.isdir(staging):
            parent = os.path.dirname(failed)
            if not os.path.isdir(parent):
                os.makedirs(parent)
            os.replace(staging, failed)
        raise

    ledger["last_success_trade_date"] = trade_date
    ledger["last_run_id"] = run_id
    ledger["last_manifest_sha256"] = manifest_sha
    ledger["updated_at"] = current.astimezone().isoformat()
    _atomic_json(ledger_path, ledger)
    return {"status": "SUCCESS", "account_id": account_id,
            "trade_date": trade_date, "run_id": run_id, "path": completed,
            "orders": len(orders), "trades": len(trades),
            "manifest_sha256": manifest_sha,
            "acceptance_smoke": bool(acceptance_smoke)}


def _order_row(raw, account_id, account_type, trade_date):
    _identity(raw, account_id, trade_date, "m_strInsertDate", "ORDER")
    return {
        "account_id": account_id,
        "account_type": account_type,
        "trade_date": trade_date,
        "exchange_id": _required_text(raw.get("m_strExchangeID"),
                                      "ORDER.m_strExchangeID").upper(),
        "instrument_id": _required_text(raw.get("m_strInstrumentID"),
                                        "ORDER.m_strInstrumentID"),
        "order_sys_id": _required_text(raw.get("m_strOrderSysID"),
                                       "ORDER.m_strOrderSysID"),
        "order_ref": _text(raw.get("m_strOrderRef")),
        "order_time": _time6(raw.get("m_strInsertTime"),
                             "ORDER.m_strInsertTime"),
        "order_status": _integer(raw.get("m_nOrderStatus"),
                                 "ORDER.m_nOrderStatus"),
        "order_submit_status": _integer(raw.get("m_nOrderSubmitStatus"),
                                        "ORDER.m_nOrderSubmitStatus"),
        "direction": _integer(raw.get("m_nDirection"), "ORDER.m_nDirection"),
        "offset_flag": _integer(raw.get("m_nOffsetFlag"),
                                "ORDER.m_nOffsetFlag"),
        "price_type": _integer(raw.get("m_nOrderPriceType"),
                               "ORDER.m_nOrderPriceType"),
        "limit_price": _number(raw.get("m_dLimitPrice"),
                               "ORDER.m_dLimitPrice"),
        "volume_original": _integer(raw.get("m_nVolumeTotalOriginal"),
                                    "ORDER.m_nVolumeTotalOriginal"),
        "volume_traded": _integer(raw.get("m_nVolumeTraded"),
                                  "ORDER.m_nVolumeTraded"),
        "volume_remaining": _integer(raw.get("m_nVolumeTotal"),
                                     "ORDER.m_nVolumeTotal"),
        "traded_price": _number(raw.get("m_dTradedPrice"),
                                "ORDER.m_dTradedPrice"),
        "trade_amount": _number(raw.get("m_dTradeAmount"),
                                "ORDER.m_dTradeAmount"),
        "cancel_amount": _number(raw.get("m_dCancelAmount"),
                                 "ORDER.m_dCancelAmount"),
        "error_id": _integer(raw.get("m_nErrorID"), "ORDER.m_nErrorID"),
        "error_message": _text(raw.get("m_strErrorMsg")),
        "cancel_info": _text(raw.get("m_strCancelInfo")),
        "remark": _text(raw.get("m_strRemark")),
        "raw_json": _raw_json(raw),
    }


def _trade_row(raw, account_id, account_type, trade_date):
    _identity(raw, account_id, trade_date, "m_strTradeDate", "DEAL")
    return {
        "account_id": account_id,
        "account_type": account_type,
        "trade_date": trade_date,
        "exchange_id": _required_text(raw.get("m_strExchangeID"),
                                      "DEAL.m_strExchangeID").upper(),
        "instrument_id": _required_text(raw.get("m_strInstrumentID"),
                                        "DEAL.m_strInstrumentID"),
        "trade_id": _required_text(raw.get("m_strTradeID"),
                                   "DEAL.m_strTradeID"),
        "order_sys_id": _required_text(raw.get("m_strOrderSysID"),
                                       "DEAL.m_strOrderSysID"),
        "order_ref": _text(raw.get("m_strOrderRef")),
        "trade_time": _time6(raw.get("m_strTradeTime"),
                             "DEAL.m_strTradeTime"),
        "direction": _integer(raw.get("m_nDirection"), "DEAL.m_nDirection"),
        "offset_flag": _integer(raw.get("m_nOffsetFlag"),
                                "DEAL.m_nOffsetFlag"),
        "price_type": _integer(raw.get("m_nOrderPriceType"),
                               "DEAL.m_nOrderPriceType"),
        "price": _number(raw.get("m_dPrice"), "DEAL.m_dPrice"),
        "volume": _integer(raw.get("m_nVolume"), "DEAL.m_nVolume"),
        "trade_amount": _number(raw.get("m_dTradeAmount"),
                                "DEAL.m_dTradeAmount"),
        "commission": _number(raw.get("m_dCommission"),
                              "DEAL.m_dCommission"),
        "remark": _text(raw.get("m_strRemark")),
        "raw_json": _raw_json(raw),
    }


def _identity(raw, account_id, trade_date, date_field, kind):
    if _required_text(raw.get("m_strAccountID"), kind + ".m_strAccountID") != account_id:
        raise ValueError(kind + " account identity mismatch")
    if _date8(raw.get(date_field), kind + "." + date_field) != trade_date:
        raise ValueError(kind + " trade date mismatch")


def _object_record(value):
    record = {}
    for name in dir(value):
        if not name.startswith("m_"):
            continue
        try:
            item = getattr(value, name)
        except Exception:
            continue
        if not callable(item):
            record[name] = _json_value(item)
    return record


def _json_value(value):
    if value is None or isinstance(value, (bool, int)):
        return value
    if isinstance(value, float):
        if math.isnan(value):
            return "NaN"
        if math.isinf(value):
            return "Infinity" if value > 0 else "-Infinity"
        return value
    if isinstance(value, bytes):
        for encoding in ("utf-8", "gbk"):
            try:
                return value.decode(encoding)
            except UnicodeDecodeError:
                pass
        return value.hex()
    if isinstance(value, str):
        return value
    return str(value)


def _raw_json(raw):
    return json.dumps(raw, ensure_ascii=True, sort_keys=True,
                      separators=(",", ":"), allow_nan=False)


def _write_csv(path, columns, rows):
    with io.open(path, "w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=columns, extrasaction="raise")
        writer.writeheader()
        writer.writerows(rows)
        stream.flush()
        os.fsync(stream.fileno())


def _file_entry(path, columns, raw_rows, row_count):
    fields = sorted(set(name for row in raw_rows for name in row))
    return {"name": os.path.basename(path), "rows": row_count,
            "bytes": os.path.getsize(path), "sha256": _sha256(path),
            "columns": list(columns), "source_fields": fields}


def _sum(rows, field):
    value = sum((decimal.Decimal(row[field]) for row in rows), decimal.Decimal(0))
    return format(value, "f")


def _unique(rows, fields, name):
    keys = [tuple(row[field] for field in fields) for row in rows]
    if len(keys) != len(set(keys)):
        raise ValueError("duplicate " + name + " business key")


def _number(value, name):
    if isinstance(value, bool) or not isinstance(value, numbers.Number):
        raise ValueError(name + " must be numeric")
    result = decimal.Decimal(str(value))
    if not result.is_finite():
        raise ValueError(name + " must be finite")
    return format(result, "f")


def _integer(value, name):
    if isinstance(value, bool) or not isinstance(value, numbers.Integral):
        raise ValueError(name + " must be an integer")
    return str(int(value))


def _time6(value, name):
    text = _required_text(value, name)
    if not text.isdigit() or len(text) > 6:
        raise ValueError(name + " must contain at most six digits")
    text = text.zfill(6)
    dt.datetime.strptime(text, "%H%M%S")
    return text


def _date8(value, name):
    text = _required_text(value, name)
    if len(text) != 8 or not text.isdigit():
        raise ValueError(name + " must be YYYYMMDD")
    dt.datetime.strptime(text, "%Y%m%d")
    return text


def _text(value):
    return "" if value is None else str(value)


def _required_text(value, name):
    text = _text(value).strip()
    if not text:
        raise ValueError(name + " must be non-empty")
    return text


def _account_id(value):
    text = _required_text(value, "account")
    allowed = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-"
    if len(text) > 64 or any(char not in allowed for char in text):
        raise ValueError("injected account is unsafe for a directory name")
    return text


def _ledger_path(state_root, account_id):
    return os.path.join(os.path.abspath(state_root), "account_id=" + account_id,
                        "ledger.json")


def _recover_completed(output_root, account_id, trade_date):
    root = os.path.join(os.path.abspath(output_root), "account_id=" + account_id,
                        "completed", "trade_date=" + trade_date)
    if not os.path.isdir(root):
        return None
    runs = []
    for name in sorted(os.listdir(root)):
        path = os.path.join(root, name)
        if os.path.isdir(path) and os.path.isfile(os.path.join(path, "SUCCESS")):
            runs.append(path)
    if not runs:
        return None
    if len(runs) != 1:
        raise ValueError("multiple successful source runs exist for one account date")
    path = runs[0]
    manifest_path = os.path.join(path, "manifest.json")
    sha_path = os.path.join(path, "manifest.sha256")
    if not os.path.isfile(manifest_path) or not os.path.isfile(sha_path):
        raise ValueError("completed source run identity evidence is incomplete")
    with io.open(manifest_path, "r", encoding="utf-8") as stream:
        manifest = json.load(stream)
    with io.open(sha_path, "r", encoding="ascii") as stream:
        expected_sha = stream.read().strip()
    actual_sha = _sha256(manifest_path)
    if (expected_sha != actual_sha or manifest.get("run_id") != os.path.basename(path)
            or manifest.get("account_id") != account_id
            or manifest.get("trade_date") != trade_date):
        raise ValueError("completed source run identity evidence is invalid")
    return {"run_id": manifest["run_id"], "manifest_sha256": actual_sha,
            "path": path, "orders": manifest["files"]["orders"]["rows"],
            "trades": manifest["files"]["trades"]["rows"]}


def _read_ledger(path, account_id):
    if not os.path.isfile(path):
        return {"schema_version": 1, "account_id": account_id,
                "last_success_trade_date": None}
    with io.open(path, "r", encoding="utf-8") as stream:
        value = json.load(stream)
    if value.get("schema_version") != 1 or value.get("account_id") != account_id:
        raise ValueError("collector ledger identity is invalid")
    return value


def _atomic_json(path, value):
    parent = os.path.dirname(path)
    if not os.path.isdir(parent):
        os.makedirs(parent)
    temporary = path + ".tmp_" + uuid.uuid4().hex
    try:
        _write_json(temporary, value)
        os.replace(temporary, path)
    finally:
        if os.path.isfile(temporary):
            os.remove(temporary)


def _write_json(path, value):
    with io.open(path, "w", encoding="utf-8") as stream:
        json.dump(value, stream, ensure_ascii=True, indent=2, sort_keys=True,
                  allow_nan=False)
        stream.flush()
        os.fsync(stream.fileno())


def _write_bytes(path, value):
    with open(path, "wb") as stream:
        stream.write(value)
        stream.flush()
        os.fsync(stream.fileno())


def _sha256(path):
    digest = hashlib.sha256()
    with open(path, "rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _next_at(now, hour, minute):
    value = now.replace(hour=hour, minute=minute, second=0, microsecond=0)
    return value if value > now else value + dt.timedelta(days=1)


def _injected(name):
    value = globals().get(name)
    if value is None:
        raise RuntimeError(name + " was not injected by QMT strategy trading")
    return value
