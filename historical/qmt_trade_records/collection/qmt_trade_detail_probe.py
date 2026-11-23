#coding:gbk
"""Fail-closed QMT built-in Python probe for ACCOUNT, ORDER, and DEAL."""
from __future__ import print_function

import datetime as dt
import hashlib
import json
import math
import os
import shutil
import uuid


PROBE_ENABLED = False
OUTPUT_ROOT = r"D:\projects\pro\data-platform\artifacts\historical\qmt_trade_records\evidence\field_probe"
CONTRACT = "qmt_trade_detail_probe_v1"
DATA_TYPES = ("ACCOUNT", "ORDER", "DEAL")
ACCOUNT_TYPES = ("FUTURE", "STOCK", "CREDIT", "HUGANGTONG",
                 "SHENGANGTONG", "STOCK_OPTION")


def init(C):
    if PROBE_ENABLED:
        C.set_account(_injected("account"))
    return None


def after_init(C):
    if not PROBE_ENABLED:
        print("QMT_TRADE_DETAIL_PROBE_DISABLED")
        return None
    result = run_probe(get_trade_detail_data, _injected("account"),
                       _injected("accountType"), OUTPUT_ROOT)
    print("QMT_TRADE_DETAIL_PROBE_COMPLETE path={}".format(result["path"]))
    return result


def handlebar(C):
    return None


def run_probe(query, account_id, account_type, output_root, now=None):
    account_id = _account_id(account_id)
    account_type = _required_text(account_type, "accountType").upper()
    if account_type not in ACCOUNT_TYPES:
        raise ValueError("ACCOUNT_TYPE is unsupported")
    if not callable(query):
        raise ValueError("query must be callable")

    current = now or dt.datetime.now()
    generated_at = current.astimezone().isoformat()
    queries = {}
    for data_type in DATA_TYPES:
        objects = query(account_id, account_type, data_type)
        if objects is None:
            raise RuntimeError(data_type + " query returned None")
        records = [_object_record(item) for item in list(objects)]
        fields = sorted(set(key for record in records for key in record))
        queries[data_type] = {
            "count": len(records),
            "fields": fields,
            "records": records,
        }
    if queries["ACCOUNT"]["count"] != 1:
        raise RuntimeError("ACCOUNT query must return exactly one logged-in account")
    returned_id = queries["ACCOUNT"]["records"][0].get("m_strAccountID")
    if str(returned_id).strip() != account_id:
        raise RuntimeError("ACCOUNT query identity does not match injected account")

    document = {
        "schema_version": 1,
        "contract": CONTRACT,
        "generated_at": generated_at,
        "account_id": account_id,
        "account_type": account_type,
        "queries": queries,
    }
    output = _publish(document, output_root, current)
    return {"status": "PASS", "path": output, "document": document}


def _object_record(value):
    record = {}
    for name in dir(value):
        if not name.startswith("m_"):
            continue
        try:
            item = getattr(value, name)
        except Exception:
            continue
        if callable(item):
            continue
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


def _publish(document, output_root, current):
    root = os.path.abspath(_required_text(output_root, "OUTPUT_ROOT"))
    if not os.path.isdir(root):
        os.makedirs(root)
    stamp = current.strftime("%Y%m%dT%H%M%S")
    account_root = os.path.join(root, "account_id=" + document["account_id"])
    if not os.path.isdir(account_root):
        os.makedirs(account_root)
    run_name = "probe_{}_{}".format(stamp, uuid.uuid4().hex[:8])
    staging = os.path.join(account_root, "." + run_name + ".staging")
    completed = os.path.join(account_root, run_name)
    os.makedirs(staging)
    try:
        payload = json.dumps(
            document, ensure_ascii=True, indent=2, sort_keys=True,
            allow_nan=False).encode("utf-8")
        evidence = os.path.join(staging, "probe.json")
        with open(evidence, "wb") as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        digest = hashlib.sha256(payload).hexdigest()
        _write_bytes(os.path.join(staging, "probe.sha256"),
                     (digest + "\n").encode("ascii"))
        _write_bytes(os.path.join(staging, "PROBE_COMPLETE"), b"\n")
        os.replace(staging, completed)
    except Exception:
        shutil.rmtree(staging, ignore_errors=True)
        raise
    return completed


def _write_bytes(path, value):
    with open(path, "wb") as stream:
        stream.write(value)
        stream.flush()
        os.fsync(stream.fileno())


def _required_text(value, name):
    if not isinstance(value, str) or not value.strip():
        raise ValueError(name + " must be configured")
    return value.strip()


def _account_id(value):
    value = _required_text(value, "account")
    allowed = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-"
    if len(value) > 64 or any(char not in allowed for char in value):
        raise ValueError("injected account is unsafe for a directory name")
    return value


def _injected(name):
    value = globals().get(name)
    if value is None:
        raise RuntimeError(name + " was not injected by QMT strategy trading")
    return value
