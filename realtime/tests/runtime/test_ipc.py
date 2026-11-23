from __future__ import annotations

from pathlib import Path

import pytest

from realtime.runtime.ipc import (
    DurableIpcBus,
    IpcBackpressure,
    IpcError,
    IpcTopicConfig,
)


def topics(*, capacity: int = 2) -> tuple[IpcTopicConfig, ...]:
    return (
        IpcTopicConfig(
            "raw-facts",
            writer_role="raw-worker",
            consumer_roles=("l2-worker", "bar-worker"),
            capacity=capacity,
        ),
    )


def test_ipc_is_bounded_and_prunes_only_after_every_consumer_ack(tmp_path: Path) -> None:
    root = tmp_path / "ipc"
    with DurableIpcBus(root=root, role="raw-worker", topics=topics()) as writer:
        first = writer.publish("raw-facts", {"event_id": "raw-1"}, idempotency_key="raw-1")
        writer.publish("raw-facts", {"event_id": "raw-2"}, idempotency_key="raw-2")
        with pytest.raises(IpcBackpressure, match="capacity"):
            writer.publish("raw-facts", {"event_id": "raw-3"}, idempotency_key="raw-3")

    with DurableIpcBus(root=root, role="l2-worker", topics=topics()) as l2:
        messages = l2.read("raw-facts", max_messages=2)
        assert [item.sequence for item in messages] == [1, 2]
        l2.acknowledge(messages[0])
    with DurableIpcBus(root=root, role="bar-worker", topics=topics()) as bars:
        bars.acknowledge(bars.read("raw-facts", max_messages=1)[0])

    with DurableIpcBus(root=root, role="raw-worker", topics=topics()) as writer:
        third = writer.publish("raw-facts", {"event_id": "raw-3"}, idempotency_key="raw-3")
        assert third.sequence == 3
        snapshot = writer.snapshots()[0]
        assert snapshot.pending_messages == 2
        assert snapshot.capacity == 2
        assert first.message_sha256 != third.message_sha256


def test_ipc_role_lock_and_topology_are_fail_closed(tmp_path: Path) -> None:
    root = tmp_path / "ipc"
    first = DurableIpcBus(root=root, role="raw-worker", topics=topics())
    try:
        with pytest.raises(IpcError, match="active process lock"):
            DurableIpcBus(root=root, role="raw-worker", topics=topics())
        with pytest.raises(IpcError, match="configured topic writer"):
            with DurableIpcBus(root=root, role="l2-worker", topics=topics()) as reader:
                reader.publish("raw-facts", {"event_id": "raw-1"}, idempotency_key="raw-1")
        with pytest.raises(IpcError, match="incompatible"):
            DurableIpcBus(root=root, role="bar-worker", topics=topics(capacity=3))
    finally:
        first.close()


def test_ipc_checksum_and_ack_order_fail_closed(tmp_path: Path) -> None:
    root = tmp_path / "ipc"
    with DurableIpcBus(root=root, role="raw-worker", topics=topics()) as writer:
        writer.publish("raw-facts", {"event_id": "raw-1"}, idempotency_key="raw-1")
        writer.publish("raw-facts", {"event_id": "raw-2"}, idempotency_key="raw-2")
    with DurableIpcBus(root=root, role="l2-worker", topics=topics()) as reader:
        messages = reader.read("raw-facts", max_messages=2)
        with pytest.raises(IpcError, match="contiguously"):
            reader.acknowledge(messages[1])

    import sqlite3

    connection = sqlite3.connect(root / "ipc.sqlite3")
    body = connection.execute(
        "SELECT body_json FROM message WHERE topic = 'raw-facts' AND sequence = 1"
    ).fetchone()[0]
    connection.execute(
        "UPDATE message SET body_json = ? WHERE topic = 'raw-facts' AND sequence = 1",
        (sqlite3.Binary(body.replace(b"raw-1", b"raw-x")),),
    )
    connection.commit()
    connection.close()
    with DurableIpcBus(root=root, role="l2-worker", topics=topics()) as reader:
        with pytest.raises(IpcError, match="checksum"):
            reader.read("raw-facts", max_messages=1)


def test_ipc_publish_is_idempotent_and_rejects_conflicting_retry(tmp_path: Path) -> None:
    root = tmp_path / "ipc"
    with DurableIpcBus(root=root, role="raw-worker", topics=topics()) as writer:
        first = writer.publish(
            "raw-facts", {"event_id": "raw-1"}, idempotency_key="raw-1"
        )
        retry = writer.publish(
            "raw-facts", {"event_id": "raw-1"}, idempotency_key="raw-1"
        )
        assert retry == first
        assert writer.snapshots()[0].pending_messages == 1
        with pytest.raises(IpcError, match="conflicts"):
            writer.publish(
                "raw-facts", {"event_id": "changed"}, idempotency_key="raw-1"
            )


def test_ipc_missing_next_message_fails_closed(tmp_path: Path) -> None:
    import sqlite3

    root = tmp_path / "ipc"
    with DurableIpcBus(root=root, role="raw-worker", topics=topics()) as writer:
        writer.publish("raw-facts", {"event_id": "raw-1"}, idempotency_key="raw-1")
    connection = sqlite3.connect(root / "ipc.sqlite3")
    connection.execute("DELETE FROM message WHERE topic = 'raw-facts' AND sequence = 1")
    connection.commit()
    connection.close()
    with DurableIpcBus(root=root, role="l2-worker", topics=topics()) as reader:
        with pytest.raises(IpcError, match="missing"):
            reader.read("raw-facts", max_messages=1)


def test_ipc_connection_can_be_owned_by_service_and_used_by_worker_thread(
    tmp_path: Path,
) -> None:
    from threading import Thread

    root = tmp_path / "ipc"
    writer = DurableIpcBus(root=root, role="raw-worker", topics=topics())
    errors: list[BaseException] = []

    def publish() -> None:
        try:
            writer.publish("raw-facts", {"event_id": "raw-1"}, idempotency_key="raw-1")
        except BaseException as error:
            errors.append(error)

    thread = Thread(target=publish)
    thread.start()
    thread.join()
    try:
        assert errors == []
        assert writer.snapshots()[0].pending_messages == 1
    finally:
        writer.close()
