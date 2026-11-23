from __future__ import annotations

import asyncio
import hashlib
import json

import pytest

from realtime.consumer import (
    BoundedEventBuffer,
    CoalescingJsonResumeStore,
    ConsumerBackpressureError,
    ConsumerResyncRequired,
    checkpoint_processed,
    decode_realtime_message,
    encode_raw_binary_frame,
    read_session,
)


def text_event(event_type: str = "l2.book", **extra: object) -> str:
    return json.dumps(
        {
            "event_type": event_type,
            "event_id": "event-1",
            "subscription_id": "sub-1",
            "source_id": "qmt",
            "stream": "l2-book",
            "published_at_utc_ns": 1,
            "payload": {},
            **extra,
        }
    )


def binary_event(raw_payload: bytes) -> bytes:
    return encode_raw_binary_frame(
        {
            "event_type": "raw.frame",
            "event_id": "raw-1",
            "subscription_id": "sub-1",
            "source_id": "qmt",
            "stream": "raw",
            "published_at_utc_ns": 1,
            "payload": {"payload_hash_sha256": hashlib.sha256(raw_payload).hexdigest()},
            "_raw_payload_bytes": raw_payload,
        }
    )


async def messages(*items: str | bytes):
    for item in items:
        yield item


def test_decoder_accepts_json_and_binary_without_base64() -> None:
    assert decode_realtime_message(text_event()).event_type == "l2.book"
    decoded = decode_realtime_message(binary_event(b"exact"))
    assert decoded.event_type == "raw.frame"
    assert decoded.raw_payload == b"exact"


def test_reader_never_waits_for_full_business_queue() -> None:
    async def run() -> None:
        buffer = BoundedEventBuffer(capacity=1)
        with pytest.raises(ConsumerBackpressureError):
            await read_session(messages(text_event(), text_event()), buffer=buffer)
        assert buffer.depth == 1
        assert buffer.overflow_total == 1

    asyncio.run(run())


def test_resume_store_restores_processed_tokens_after_restart(tmp_path) -> None:
    async def run() -> None:
        path = (tmp_path / "resume.json").resolve()
        original = CoalescingJsonResumeStore(path)
        original.observe("qmt:2026-10-08:raw", "processed-cursor")
        await original.flush()
        restored = CoalescingJsonResumeStore(path)
        assert restored.token("qmt:2026-10-08:raw") == "processed-cursor"
        assert restored.token("qmt:2026-10-09:raw") is None
        assert not await restored.flush()
        restored.observe("qmt:2026-10-08:bars", "bar-cursor")
        await asyncio.gather(restored.flush(), restored.flush())
        again = CoalescingJsonResumeStore(path)
        assert again.token("qmt:2026-10-08:raw") == "processed-cursor"
        assert again.token("qmt:2026-10-08:bars") == "bar-cursor"
    asyncio.run(run())


@pytest.mark.parametrize("document", ["{", '{"version":2,"tokens":{}}',
    '{"version":1,"tokens":{"qmt":null}}', '{"version":1,"tokens":{"":"x"}}',
    '{"version":true,"tokens":{}}', '{"version":1,"tokens":[]}'])
def test_resume_store_rejects_corrupt_checkpoint_without_overwriting(tmp_path, document) -> None:
    path = (tmp_path / "resume.json").resolve()
    path.write_text(document, encoding="utf-8")
    with pytest.raises(ValueError):
        CoalescingJsonResumeStore(path)
    assert path.read_text(encoding="utf-8") == document


def test_reader_turns_server_resync_into_terminal_session_signal() -> None:
    async def run() -> None:
        buffer = BoundedEventBuffer()
        event = json.loads(text_event("control.resync_required"))
        event["payload"] = {"reason": "consumer_queue_full"}
        with pytest.raises(ConsumerResyncRequired, match="consumer_queue_full"):
            await read_session(messages(json.dumps(event)), buffer=buffer)

    asyncio.run(run())


def test_resume_checkpoint_is_coalesced_and_flushed_off_read_path(tmp_path) -> None:
    async def run() -> None:
        store = CoalescingJsonResumeStore(
            (tmp_path / "resume.json").resolve(), flush_interval_seconds=60
        )
        buffer = BoundedEventBuffer()
        await read_session(
            messages(
                text_event(resume_token="token-1"),
                text_event(resume_token="token-2"),
            ),
            buffer=buffer,
        )
        first = await buffer.get()
        second = await buffer.get()
        assert checkpoint_processed(
            first,
            resume_store=store,
            resume_key="qmt:l2-book:600000.SH",
        )
        assert checkpoint_processed(
            second,
            resume_store=store,
            resume_key="qmt:l2-book:600000.SH",
        )
        assert store.token("qmt:l2-book:600000.SH") == "token-2"
        assert not (tmp_path / "resume.json").exists()
        assert await store.flush()
        saved = json.loads((tmp_path / "resume.json").read_text(encoding="utf-8"))
        assert saved["tokens"]["qmt:l2-book:600000.SH"] == "token-2"

    asyncio.run(run())
