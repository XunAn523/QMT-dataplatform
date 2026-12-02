"""Independent executable Book ABI specification; no production fitting logic."""
import struct

FIXED = 896
STRINGS = ("symbol", "source_session_id", "book_epoch", "quality", "quantity_policy_sha256")


def encode(book):
    data = bytearray(FIXED)
    data[:4] = b"QBK1"
    struct.pack_into("<HH", data, 4, 1, 1)
    flags = int(book.get("quality_scope") == "GENERATION_ONLY_V1") | (2 if "quantity_unit" in book else 0)
    flags |= (4 if book["source_time_ns"] is not None else 0) | (8 if book["sdk_received_time_ns"] is not None else 0)
    struct.pack_into("<I", data, 12, flags)
    for key, off in (("source_generation", 88), ("book_sequence", 104)):
        value = book[key]
        if type(value) is not int or not 0 < value < 1 << 128:
            raise ValueError("business sequence range")
        data[off:off+16] = value.to_bytes(16, "little")
    for key, off in (("source_time_ns", 120), ("trigger_source_time_ns", 128),
                     ("sdk_received_time_ns", 136), ("trigger_sdk_received_time_ns", 144)):
        struct.pack_into("<q", data, off, book[key] or 0)

    def append(off, body):
        struct.pack_into("<II", data, off, len(data), len(body))
        data.extend(body)

    for i, key in enumerate(STRINGS):
        append(160+i*8, book.get(key, "").encode("utf-8"))
    for off, key in ((200, "quality_reasons"), (208, "diagnostic_reasons")):
        values = sorted(set(book.get(key, [])))
        blob = bytearray(struct.pack("<I", len(values)))
        for value in values:
            raw = value.encode("utf-8")
            blob.extend(struct.pack("<I", len(raw))+raw)
        append(off, blob)
    for side, key in enumerate(("bids", "asks")):
        if len(book[key]) > 10:
            raise ValueError("depth")
        struct.pack_into("<I", data, 152+4*side, len(book[key]))
        for index, level in enumerate(book[key]):
            for column, field in enumerate(("price", "quantity")):
                value = level[field]
                off = 224 + (side*10+index)*32 + column*16
                if type(value) is float:
                    struct.pack_into("<II", data, off, 1, 0)
                    struct.pack_into("<d", data, off+8, value)
                elif type(value) is int and -(1 << 63) <= value < 1 << 63:
                    struct.pack_into("<IIq", data, off, 0, 0, value)
                elif type(value) is int:
                    raw = abs(value).to_bytes((abs(value).bit_length()+7)//8, "little")
                    struct.pack_into("<IIQ", data, off, 2 if value > 0 else 3, len(raw), len(data))
                    data.extend(raw)
                else:
                    raise ValueError("number type")
    if len(data) > 16*1024*1024:
        raise ValueError("frame capacity")
    struct.pack_into("<I", data, 8, len(data))
    return bytes(data)


def golden():
    return dict(symbol="600000.SH", source_session_id="mock-session", book_epoch="mock-epoch",
                source_generation=(1 << 64)-1, book_sequence=(1 << 65)+3,
                source_time_ns=None, trigger_source_time_ns=100,
                sdk_received_time_ns=None, trigger_sdk_received_time_ns=101,
                quality="COMPLETE", quality_scope="GENERATION_ONLY_V1", quality_reasons=[],
                diagnostic_reasons=["UNIT_UNVERIFIED", "来源切换"],
                bids=[dict(price=10.25, quantity=(1 << 90)+7)],
                asks=[dict(price=11, quantity=123)])
