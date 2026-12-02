"""Stable, versioned L2 archive records and framed local journal groups."""

import hashlib
import json
import re
import struct
import zlib
from datetime import date

MAX_ROWS = 1024
MAX_BYTES = 16 * 1024 * 1024
MAX_SEQ = (1 << 63) - 1
MAGIC = b"QMTFIT01"
HEADER = struct.Struct(">8sII")


class ArchiveError(RuntimeError):
    """The requested layer cannot confirm coverage."""


class IntegrityError(ArchiveError):
    """Content differs from an immutable identity or receipt."""


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"),
                      ensure_ascii=True, allow_nan=False).encode("ascii")


def sha(data):
    return hashlib.sha256(data).hexdigest()


def digest(value):
    return sha(canonical(value))


def identifier(value):
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,95}", value):
        raise ValueError("invalid archive identifier")
    return value


def stream(run, shard, day, profile, engine):
    for value in (run, shard, profile, engine):
        identifier(value)
    if date.fromisoformat(day).isoformat() != day:
        raise ValueError("canonical trading date required")
    return dict(run=run, shard=shard, day=day, profile=profile, engine=engine)


def fit(meta, seq, request, response):
    decision = response["result"]
    public = decision.get("outputs", []) if isinstance(decision, dict) else []
    if response["public"] is not None:
        public = [response["public"]]
    outputs = [dict(stage="internal", book=item) for item in response["fitted"]]
    outputs.extend(dict(stage="public", book=item) for item in public)
    if isinstance(decision, dict) and "outputs" in decision:
        decision = {key: value for key, value in decision.items() if key != "outputs"}
    if request["op"] in {"apply", "gap"} and isinstance(decision, (list, dict)) and response["fitted"]:
        if "outcome" not in decision:
            decision = {"outcome": "fitted"}
    raw = request.get("input", {})
    body = {
        "request": request,
        "origin_id": raw.get("event_id"),
        "decision": decision,
        "error": response["error"],
        "state_sha256": digest(response["state"]),
        "outputs": outputs,
    }
    if "delivery" in response:
        body["delivery"] = response["delivery"]
    return record(meta, seq, seq, "fit" if outputs else "decision", body)


def gap(meta, first, last, reason):
    if not isinstance(reason, str) or not reason or len(reason) > 256:
        raise ValueError("invalid archive gap reason")
    return record(meta, first, last, "gap", {"reason": reason})


def record(meta, first, last, kind, body):
    if type(first) is not int or type(last) is not int or not 1 <= first <= last <= MAX_SEQ:
        raise ValueError("invalid sequence range")
    if meta != stream(**meta) or kind not in {"fit", "decision", "gap"} or (kind != "gap" and last != first):
        raise ValueError("invalid record")
    identity = digest([meta["run"], meta["shard"], first])
    content = dict(schema=1, stream=meta, seq=first, end=last, kind=kind, record_id=identity, body=body)
    return dict(content, content_sha256=digest(content))


def validate_group(rows):
    if not 1 <= len(rows) <= MAX_ROWS:
        raise ValueError("journal row limit")
    meta = rows[0]["stream"]
    next_seq = rows[0]["seq"]
    for row in rows:
        expected = record(meta, row["seq"], row["end"], row["kind"], row["body"])
        if row["seq"] != next_seq or canonical(row) != canonical(expected):
            raise IntegrityError("journal sequence or record hash mismatch")
        next_seq = row["end"] + 1
    payload = canonical(rows)
    if len(payload) > MAX_BYTES:
        raise ValueError("journal byte limit")
    return payload


def encode(rows):
    payload = validate_group(rows)
    return HEADER.pack(MAGIC, len(payload), zlib.crc32(payload)) + payload


def decode(frame):
    if len(frame) < HEADER.size:
        raise EOFError("incomplete journal header")
    magic, size, crc = HEADER.unpack_from(frame)
    if magic != MAGIC or not 0 < size <= MAX_BYTES:
        raise IntegrityError("invalid journal header")
    payload = frame[HEADER.size:]
    if len(payload) < size:
        raise EOFError("incomplete journal tail")
    if len(payload) != size or zlib.crc32(payload) != crc:
        raise IntegrityError("journal size or CRC mismatch")
    try:
        rows = json.loads(payload)
        if validate_group(rows) != payload:
            raise IntegrityError("noncanonical journal payload")
    except (ValueError, TypeError, KeyError, IndexError) as exc:
        raise IntegrityError("invalid journal payload") from exc
    return rows


def batch_identity(meta, first, last):
    return digest([1, meta, first, last])
