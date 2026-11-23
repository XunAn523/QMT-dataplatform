from hashlib import sha256
import json
import struct

import pytest

from scripts.verify.verify_oct09_capture_replay import Budget, EvidenceError, decode_wire, frames_from


def test_budget_rejects_oversize_and_exhaustion():
    for size in (-1, 0, True, 8 * 1024**2 + 1):
        with pytest.raises(EvidenceError):
            Budget().consume(size)
    budget = Budget(max_frames=1, max_bytes=2)
    budget.consume(2)
    with pytest.raises(EvidenceError):
        budget.consume(1)


def test_binary_decoder_checks_exact_bytes():
    raw = b'{"fixture":1}'
    header = json.dumps({"payload": {"raw_payload_length": len(raw),
                                     "payload_hash_sha256": sha256(raw).hexdigest()}}).encode()
    wire = struct.pack(">4sBI", b"DPRW", 1, len(header)) + header + raw
    assert decode_wire(wire)[1] == raw
    for corrupted in (wire[:-1], wire[:-1] + b"x", b"DPRW", wire[:4] + b"\x02" + wire[5:]):
        with pytest.raises(EvidenceError):
            decode_wire(corrupted)


def index_fixture(tmp_path, shard, data, offset=0, length=None, checksum=None):
    index = tmp_path / "index_raw-001.jsonl"
    index.write_text(json.dumps({"wire_ref": {"shard": shard, "offset": offset,
                                             "length": len(data) if length is None else length},
                                 "wire_sha256": checksum or sha256(data).hexdigest()}), encoding="utf-8")
    return index


@pytest.mark.parametrize("shard", ["../wire_other.bin", "../private.json", "private.json"])
def test_index_cannot_escape_capture(tmp_path, shard):
    index = index_fixture(tmp_path, shard, b"{}")
    with pytest.raises(EvidenceError, match="scope"):
        list(frames_from(index, Budget()))


def test_wire_range_and_checksum_checks(tmp_path):
    (tmp_path / "wire_raw-001.bin").write_bytes(b"{}")
    good = index_fixture(tmp_path, "wire_raw-001.bin", b"{}")
    assert list(frames_from(good, Budget())) == [({}, None)]
    for kwargs in ({"offset": -1}, {"length": 3}, {"checksum": "bad"}):
        index = index_fixture(tmp_path, "wire_raw-001.bin", b"{}", **kwargs)
        with pytest.raises(EvidenceError):
            list(frames_from(index, Budget()))
