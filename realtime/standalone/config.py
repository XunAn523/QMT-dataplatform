"""Validated profile for one application owner and loopback endpoints."""

import hashlib
import json
import os
import re
from datetime import date
from pathlib import Path
from urllib.parse import urlsplit

from realtime.intraday_quote_bars.clickhouse_schema import validate_database
from realtime.intraday_quote_bars.qmt_l1_units import validate_l1_unit_contract
from realtime.streaming.trading_calendar import china_a_share_calendar, load_trading_calendar_manifest


def pairs(items):
    result = {}
    for key, value in items:
        if key in result:
            raise ValueError("duplicate JSON field")
        result[key] = value
    return result


def sha_file(path):
    with path.open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


def exact(value, names):
    if not isinstance(value, dict) or value.keys() != set(names.split()):
        raise ValueError("unexpected or missing profile field")


def symbols(values, maximum=None):
    if (not isinstance(values, list) or not values or (maximum is not None and len(values) > maximum)
            or not all(isinstance(s, str) and re.fullmatch(r"[0-9]{6}\.(SH|SZ|BJ)", s) for s in values)
            or len(set(values)) != len(values)):
        raise ValueError("invalid symbol scope")
    return tuple(values)


def bounded(value, lo, hi):
    if type(value) is not int or not lo <= value <= hi:
        raise ValueError("integer outside configured bounds")
    return value


def local_endpoint(value):
    if re.fullmatch(r"tcp://127\.0\.0\.1:[1-9][0-9]{0,4}", value):
        bounded(int(value.rsplit(":", 1)[1]), 1024, 65535)
        return
    if value.startswith("ipc://") and Path(value[6:]).is_absolute() and len(value) <= 150:
        return
    raise ValueError("owner endpoints must use loopback TCP or local absolute IPC")


def load(path):
    path = Path(path).resolve()
    with path.open("rb") as reader:
        data = reader.read(256 * 1024 + 1)
    if len(data) > 256 * 1024:
        raise ValueError("profile too large")
    cfg = json.loads(data, object_pairs_hook=pairs)
    if not isinstance(cfg, dict):
        raise ValueError("standalone profile must be an object")
    storage=cfg.pop('async_storage',{'enabled':False})
    if not isinstance(storage,dict) or type(storage.get('enabled')) is not bool:
        raise ValueError('invalid async storage switch')
    if storage['enabled'] is not True:
        raise ValueError('AS5 production profiles require async_storage.enabled=true and explicit PostgreSQL settings')
    if storage['enabled']:
        exact(storage,'enabled deployment library')
        if not isinstance(storage['deployment'],str) or not re.fullmatch(r'[A-Za-z0-9_.-]{1,96}',storage['deployment']):
            raise ValueError('invalid async storage deployment identity')
        storage['library']=(path.parent/storage['library']).resolve()
        if not storage['library'].is_file():raise ValueError('missing native storage library')
    else:exact(storage,'enabled')
    local = cfg.pop("local_delivery", {"enabled": False})
    if not isinstance(local, dict) or type(local.get("enabled")) is not bool:
        raise ValueError("invalid local delivery switch")
    if local["enabled"]:
        local.setdefault("timing_profile", "normal")
        local.setdefault("archive_group_seconds", .02)
        exact(local, "enabled backend channel capacity archive_required timing_profile archive_group_seconds")
        if local["timing_profile"] not in {"normal", "pinned_above_normal", "unbound_above_normal"}:
            raise ValueError("invalid local timing profile")
        if type(local["archive_group_seconds"]) not in (int, float) or not .001 <= local["archive_group_seconds"] <= 1:
            raise ValueError("invalid archive grouping interval")
        if os.name != "nt" or local["backend"] not in {"inproc_spsc", "win_shm_spsc"}:
            raise ValueError("local delivery requires a verified Windows backend")
        if not isinstance(local["channel"], str) or not re.fullmatch(r"[A-Za-z0-9._-]{1,120}", local["channel"]):
            raise ValueError("invalid local channel name")
        bounded(local["capacity"], 1, 4096)
        if local["archive_required"] is not True:
            raise ValueError("local delivery requires lossless archive admission")
    else:
        exact(local, "enabled")
    tuning = cfg.pop("tuning", {})
    if not isinstance(tuning, dict) or set(tuning) - {"l2_batch_rows", "replay_drain_seconds"}:
        raise ValueError("invalid tuning profile")
    tuning = {"l2_batch_rows": 16, "replay_drain_seconds": 12, **tuning}
    bounded(tuning["l2_batch_rows"], 1, 16)
    bounded(tuning["replay_drain_seconds"], 5, 120)
    exact(cfg, "schema root native_bin port max_connections queue_capacity l1_symbols l2_symbols "
          "unit_contract auction_policy auction_confirmed baseline_zero_verified cross_session_verified "
          "clickhouse l2_policy source")
    if cfg["schema"] != "qmt.standalone.v1":
        raise ValueError("unsupported standalone profile")
    cfg["tuning"] = tuning
    cfg['async_storage']=storage
    if storage['enabled'] and cfg['queue_capacity']<4:
        raise ValueError('async storage needs data and control queue capacity')
    cfg["local_delivery"] = local
    cfg["l1_symbols"] = symbols(cfg["l1_symbols"])
    cfg["l2_symbols"] = symbols(cfg["l2_symbols"], 10000)
    if any(s.endswith(".BJ") for s in cfg["l2_symbols"]):
        raise ValueError("L2 policy currently supports only SH and SZ")
    for key, limits in {"port": (0, 65535), "max_connections": (1, 50),
                        "queue_capacity": (1, 4096)}.items():
        bounded(cfg[key], *limits)
    validate_l1_unit_contract(cfg["unit_contract"])
    for key in ("auction_confirmed", "baseline_zero_verified", "cross_session_verified"):
        if type(cfg[key]) is not bool:
            raise ValueError("evidence switches must be boolean")
    from realtime.intraday_quote_bars.qmt_observed_auction import POLICY
    if cfg["auction_policy"] not in ("legacy", POLICY):
        raise ValueError("unsupported auction policy")
    cfg["root"] = (path.parent / cfg["root"]).resolve()
    if cfg["root"].name != "qmt-standalone" or cfg["root"].is_symlink():
        raise ValueError("dedicated qmt-standalone root required")
    cfg["native_bin"] = (path.parent / cfg["native_bin"]).resolve()
    if cfg["l2_policy"] is not None:
        exact(cfg["l2_policy"], "path sha256")
        policy = cfg["l2_policy"]
        policy["path"] = (path.parent / policy["path"]).resolve()
    clickhouse = cfg["clickhouse"]
    exact(clickhouse, "url database")
    address = urlsplit(clickhouse["url"])
    if (address.scheme not in {"http", "https"} or address.hostname != "127.0.0.1"
            or address.username or address.password or address.query or address.fragment
            or address.path not in {"", "/"}):
        raise ValueError("dedicated local ClickHouse endpoint required")
    bounded(address.port, 1024, 65535)
    validate_database(clickhouse["database"])
    source = cfg["source"]
    if source.get("kind") == "replay":
        exact(source, "kind path sha256 day")
        if date.fromisoformat(source["day"]).isoformat() != source["day"]:
            raise ValueError("canonical replay date required")
        source["path"] = (path.parent / source["path"]).resolve()
        if sha_file(source["path"]) != source["sha256"]:
            raise ValueError("replay input hash mismatch")
        if "_it_" not in clickhouse["database"]:
            raise ValueError("replay requires an isolated ClickHouse test namespace")
        cfg["calendar"] = china_a_share_calendar()
    elif source.get("kind") == "owner":
        exact(source, "kind raw control manifest manifest_sha256 calendar calendar_sha256 market_key")
        local_endpoint(source["raw"])
        local_endpoint(source["control"])
        if source["raw"] == source["control"]:
            raise ValueError("source endpoints must differ")
        for key in ("manifest", "calendar"):
            source[key] = (path.parent / source[key]).resolve()
        if sha_file(source["manifest"]) != source["manifest_sha256"]:
            raise ValueError("source manifest checksum mismatch")
        from realtime.poller_owner.replay_callback_adapter import load_subscription_parity_manifest
        manifest = load_subscription_parity_manifest(source["manifest"])
        target = {row["lane"]: set(row["symbols"]) for row in manifest["subscriptions"]}
        if target != dict(l1tick=set(cfg["l1_symbols"]), **{
            lane: set(cfg["l2_symbols"]) for lane in ("l2quote", "l2order", "l2transaction")
        }):
            raise ValueError("SDK subscription scope differs from the approved manifest")
        cfg["calendar"] = load_trading_calendar_manifest(
            source["calendar"], expected_market_key=source["market_key"],
            expected_manifest_sha256=source["calendar_sha256"])
        if not cfg["calendar"].approved_for_production:
            raise ValueError("owner mode requires an approved calendar")
    else:
        raise ValueError("choose replay or existing SDK owner")
    return cfg


def native_binary(cfg, name):
    import os
    return cfg["native_bin"] / (name + (".exe" if os.name == "nt" else ""))
