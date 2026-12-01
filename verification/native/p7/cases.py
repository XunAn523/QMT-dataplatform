"""P7 development cases. Every outage is confined to the generated Compose project."""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Event as Signal

from confluent_kafka import Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
import psycopg
import pytest

from realtime.cluster.archive import Rgw, SharedArchive
from realtime.cluster.coordination import Coordinator, Unavailable
from realtime.cluster.history import ReplicatedHistory
from realtime.cluster.kafka import FencedIngress, KafkaBus, LogPolicy, Status
from realtime.cluster.postgres import Postgres, PublicationGate
from realtime.cluster.wire import Conflict, Event, Origin, Prefix, Route
from realtime.fit_archive.local import new_generation
from realtime.fit_archive.records import batch_identity, gap, stream
from verification.native.p4.test_archive import fact
from verification.native.p7.lab import SYNC, wait_for

DAY = "2025-07-22"
SYMBOL = "600000.SH"
PROFILE = "a" * 64
POLICY = LogPolicy(3, 2, 60_000)


def active(env, scope, *, owner="node-a", ttl=180):
    term = env.authority.prepare(scope, owner, route_epoch=1, source_epoch=1, profile=PROFILE, ttl=ttl)
    env.coordinator.fence(term)
    env.coordinator.activate(term)
    return term


def event(ordinal, kind="quote", *, l1=False):
    route = Route(2, 1, PROFILE)
    return Event(Origin("sdk", "test-session", 1, DAY, kind, ordinal, 0), SYMBOL, kind,
                 0 if l1 else route.partition(SYMBOL), ordinal, 1, 1, PROFILE, f"fact-{ordinal}".encode())


def topic(env, name, *, l1=False):
    future = env.admin.create_topics([NewTopic(name, num_partitions=1 if l1 else 2,
        replication_factor=3, config={"min.insync.replicas": "2", "cleanup.policy": "delete",
                                     "retention.ms": "600000", "retention.bytes": "-1",
                                     "unclean.leader.election.enable": "false"})],
        request_timeout=34, operation_timeout=28)[name]
    future.result(40)

    def replicas_ready():
        metadata = env.admin.list_topics(timeout=4).topics[name]
        return metadata.partitions and all(len(p.isrs) == 3 and p.leader > 0
                                            for p in metadata.partitions.values())
    wait_for(replicas_ready)
    return KafkaBus(env.lab.brokers, name, Route(2, 1, PROFILE), POLICY, l1=l1, timeout=12)


def wire_contract(env):
    first = event(1)
    wire = first.encode()
    assert Event.decode(wire) == first
    assert first.origin.key == replace(first, route_epoch=2).origin.key
    with pytest.raises(Conflict):
        Event.decode(wire[:-1] + b"p")
    with pytest.raises(Conflict):
        replace(first, partition=1 - first.partition).check_route(Route(2, 1, PROFILE))
    cursor = Prefix(1)
    assert cursor.check(first, wire)
    cursor.advance(first, wire)
    assert not cursor.check(first, wire)
    with pytest.raises(Conflict):
        reused = replace(first, ordinal=2)
        cursor.check(reused, reused.encode())
    with pytest.raises(Conflict):
        cursor.check(event(3), event(3).encode())
    with pytest.raises(Conflict):
        former = replace(event(2), source_epoch=2)
        cursor.check(former, former.encode())
    return dict(binary_integrity=True, origin_without_route_or_owner=True,
                lane_and_partition_prefix=True)


def kafka_replication(env):
    bus = topic(env, "p7-l2")
    term = active(env, "source-kafka")
    ingress = FencedIngress(env.store, bus)
    items = [event(i, kind) for i, kind in enumerate(("quote", "order", "trade", "barrier"), 1)]
    first = ingress.send(term, items[0])
    assert first.status is Status.CONFIRMED, first
    # The origin process lost the successful ACK and restarted. Kafka now has two
    # identical physical values; replay admits one logical event.
    restart = KafkaBus(env.lab.brokers, bus.topic, bus.route, POLICY, timeout=12)
    restarted_ingress = FencedIngress(env.store, restart)
    for event_ in items:
        ack = restarted_ingress.send(term, event_)
        assert ack.status is Status.CONFIRMED, ack
    with restart.replay(items[0].partition, first.offset, Prefix(1)) as replay:
        for item in items:
            received = replay.poll(12)
            assert received.event == item
            with pytest.raises(Conflict):
                replay.poll()
            replay.confirm(received)
        assert replay.poll(1) is None and replay.prefix.ordinal == 4
        checkpoint = replay.next_offset
        prefix = replay.prefix
    with restart.replay(items[0].partition, checkpoint, prefix) as replay:
        assert replay.poll(0.5) is None
    wrong = event(6)
    direct = Producer(env.lab.brokers)
    direct.produce(bus.topic, partition=wrong.partition, value=wrong.encode(), key=wrong.origin.key.encode("ascii"))
    assert not direct.flush(10)
    with restart.replay(wrong.partition, checkpoint, prefix) as replay:
        with pytest.raises(Conflict):
            replay.poll(10)

    # Advance the real broker log start and prove an obsolete checkpoint is rejected.
    tp = TopicPartition(bus.topic, items[0].partition, checkpoint)
    env.admin.delete_records([tp])[tp].result(20)
    with pytest.raises(Conflict):
        restart.replay(items[0].partition, first.offset, Prefix(1))

    l1 = topic(env, "p7-l1", l1=True)
    l1_event = event(1, "l1", l1=True)
    l1_ack = l1.send(l1_event)
    assert l1_ack.status is Status.CONFIRMED
    with l1.replay(0, l1_ack.offset, Prefix(1)) as replay:
        assert replay.poll(10).event == l1_event
    # Broker leadership may move but a lone surviving replica cannot acknowledge a new fact.
    env.lab.cmd("stop", "-t", "1", "kafka-2", "kafka-3")
    try:
        uncertain = l1.send(event(2, "l1", l1=True))
        assert uncertain.status is Status.UNKNOWN
        with pytest.raises(Conflict):
            l1.send(event(3, "l1", l1=True))
    finally:
        env.lab.cmd("start", "kafka-2", "kafka-3")
    wait_for(lambda: len(env.admin.list_topics(timeout=3).topics["p7-l1"].partitions[0].isrs) >= 2,
             seconds=100)
    assert l1.send(event(2, "l1", l1=True)).status is Status.CONFIRMED
    return dict(replication_factor=3, min_isr=2, logical_records=4, duplicate_ack_retry=True,
                checkpoint_resume=True, reordered_rejected=True, obsolete_offset_rejected=True,
                separate_l1_log=True, insufficient_isr_unknown_then_exact_retry=True)


def ownership(env):
    a = active(env, "l2-owner")
    env.authority.keepalive(a.lease)
    cache = []
    gate = PublicationGate(env.store)
    begun, release = Signal(), Signal()

    def effect():
        begun.set()
        assert release.wait(12)
        cache.append("old in-flight drained")

    with ThreadPoolExecutor(2) as jobs:
        previous = jobs.submit(gate.deliver, a, effect)
        assert begun.wait(6)
        try:
            before = env.authority.snapshot(a.scope)
            with pytest.raises(Conflict):
                env.authority.prepare(a.scope, "unexpected", route_epoch=1, source_epoch=1, profile=PROFILE)
            b = env.authority.prepare(a.scope, "node-b", route_epoch=2, source_epoch=1, profile=PROFILE,
                                      replace=a, ttl=180)
            assert b.epoch == a.epoch + 1 and b.source_epoch == a.source_epoch
            with pytest.raises(Conflict):
                env.coordinator.activate(b)
            with pytest.raises(Conflict):
                gate.deliver(before.term, lambda: cache.append("late old"))
            handoff = jobs.submit(env.coordinator.fence, b)
            assert not handoff.done()
        finally:
            release.set()
        previous.result(12)
        handoff.result(12)
    env.coordinator.activate(b)
    gate.deliver(b, lambda: cache.append("new"))
    assert cache == ["old in-flight drained", "new"]
    with pytest.raises(Conflict):
        env.store.note_wal(a, DAY, 1, "b" * 64)

    expired = active(env, "expire-lease", ttl=10)
    wait_for(lambda: not env.authority.snapshot(expired.scope).present, seconds=25)
    with pytest.raises(Conflict):
        gate.deliver(expired, lambda: pytest.fail("expired owner escaped"))
    recovered = env.authority.prepare(expired.scope, "node-b", route_epoch=1, source_epoch=3, profile=PROFILE)
    assert recovered.epoch == 2 and recovered.source_epoch == 3
    env.coordinator.fence(recovered)
    env.coordinator.activate(recovered)
    env.lab.cmd("stop", "-t", "1", "etcd-2", "etcd-3")
    try:
        with pytest.raises(Unavailable):
            gate.deliver(b, lambda: pytest.fail("minority owner escaped"))
        with pytest.raises(Unavailable):
            env.authority.prepare("minority", "node-a", route_epoch=1, source_epoch=1, profile=PROFILE)
    finally:
        env.lab.cmd("start", "etcd-2", "etcd-3")
    wait_for(lambda: env.authority.require(b), seconds=60)
    return dict(etcd_members=3, old_gate_drain=True, stale_watch_rejected=True, expired_lease=True,
                stale_storage_rejected=True, minority_no_publish_or_new_owner=True)


def wal_and_failover(env, *, failover=False):
    kwargs = dict(day=DAY, symbol=SYMBOL, label_ns=1, periods=("1m", "5m"), prefix=2, payload_sha256=PROFILE)
    if failover:
        env.lab.cmd("stop", "-t", "3", "pg")
        env.lab.cmd("exec", "-T", "pg-replica", "sh", "-c",
                    'gosu postgres pg_ctl -D "$PGDATA" -w promote')
        with psycopg.connect(env.standby_dsn, autocommit=True) as db:
            assert db.execute("SELECT pg_is_in_recovery()").fetchone() == (False,)
            assert db.execute("SELECT count(*) FROM qmt_cluster.l1_decisions").fetchone() == (2,)
        with pytest.raises(Unavailable):
            Postgres(env.standby_dsn, env.authority, synchronous_standbys=SYNC).migrate()
        return dict(old_primary_stopped=True, confirmed_keys_preserved=2,
                    new_primary_without_sync_peer_rejects_writes=True)

    term = active(env, "l1-owner")
    with pytest.raises(Conflict):
        env.store.reserve(term, **kwargs)
    env.store.note_wal(term, DAY, 2, "b" * 64)
    assert env.store.reserve(term, **kwargs) == [True, True]
    promoted = env.authority.prepare(term.scope, "node-b", route_epoch=1, source_epoch=1,
                                     profile=PROFILE, replace=term, ttl=180)
    env.coordinator.fence(promoted)
    env.coordinator.activate(promoted)
    assert env.store.reserve(promoted, **kwargs) == [False, False]
    with pytest.raises(Conflict):
        env.store.reserve(term, **kwargs)
    with psycopg.connect(env.standby_dsn, autocommit=True) as standby:
        standby.execute("SELECT pg_wal_replay_pause()")
        try:
            wait_for(lambda: standby.execute("SELECT pg_get_wal_replay_pause_state()").fetchone() == ("paused",))
            with pytest.raises(Unavailable):
                env.uncertain_store.note_wal(promoted, DAY, 3, "c" * 64)
        finally:
            standby.execute("SELECT pg_wal_replay_resume()")
    env.store.note_wal(promoted, DAY, 3, "c" * 64)
    return dict(wal_before_reserve=True, acknowledgement_loss_fail_closed=True,
                used_keys_survive_owner_handoff=True, sync_standby_pause_unconfirmed=True)


def object_and_history(env):
    term = active(env, "shared-archive", ttl=300)
    rows = [fact(1, stream("engine-run", "0", DAY, PROFILE, "qmt-l2"), symbol=SYMBOL)]
    manifest = env.archive.publish(term, rows)
    assert env.archive.publish(term, rows).version_id == manifest.version_id
    assert env.archive.read(manifest) == rows
    with pytest.raises(Conflict):
        env.archive.publish(term, [gap(rows[0]["stream"], 1, 1, "different")])
    with pytest.raises(Conflict):
        env.archive.publish(term, [gap(rows[0]["stream"], 3, 3, "no prefix")])
    assert env.archive.lookup(batch_identity(rows[0]["stream"], 3, 3)) is None
    # An overwrite of the path does not change the explicit immutable S3 version in PostgreSQL.
    env.s3.put_object(Bucket=env.bucket, Key=manifest.object_key, Body=b"new version must not shadow history")
    assert env.archive.read(manifest) == rows
    with pytest.raises(Conflict):
        env.objects.read(manifest.object_key, manifest.version_id, "0" * 64, manifest.object_size)

    more = [gap(rows[0]["stream"], 2, 2, "second")]
    missing = batch_identity(rows[0]["stream"], 2, 2)
    env.lab.cmd("exec", "-T", "rgw", "bash", "-c", 'kill -STOP "$(cat /tmp/qmt-ceph/rgw.pid)"')
    try:
        with pytest.raises(Unavailable):
            env.archive.publish(term, more)
        assert env.archive.lookup(missing) is None
    finally:
        env.lab.cmd("exec", "-T", "rgw", "bash", "-c", 'kill -CONT "$(cat /tmp/qmt-ceph/rgw.pid)"')
    more_manifest = env.archive.publish(term, more)
    assert more_manifest.batch_id == missing
    for component in ("osd", "mon"):
        extra = [gap(rows[0]["stream"], 3, 3, f"{component} stopped")]
        env.lab.cmd("exec", "-T", "rgw", "bash", "-c", f'kill -STOP "$(cat /tmp/qmt-ceph/{component}.pid)"')
        try:
            with pytest.raises(Unavailable):
                env.archive.publish(term, extra)
            assert env.archive.lookup(batch_identity(rows[0]["stream"], 3, 3)) is None
        finally:
            env.lab.cmd("exec", "-T", "rgw", "bash", "-c", f'kill -CONT "$(cat /tmp/qmt-ceph/{component}.pid)"')

    replica_map = {"ch-1": env.ch1, "ch-2": env.ch2}
    projection = ReplicatedHistory(env.archive, new_generation(), replica_map, quorum=2)
    projection.bootstrap()
    checksum = projection.import_batch(term, manifest.batch_id)
    assert projection.import_batch(term, manifest.batch_id) == checksum
    env.lab.cmd("stop", "-t", "1", "ch-1")
    try:
        assert len(projection.read_batch(manifest.batch_id, "book_outputs")) == 1
    finally:
        env.lab.cmd("start", "ch-1")
    wait_for(lambda: env.ch1.client.command("SELECT 1"))
    env.lab.cmd("stop", "-t", "1", "ch-2")
    try:
        with pytest.raises(Unavailable):
            projection.import_batch(term, more_manifest.batch_id)
        with pytest.raises(Unavailable):
            projection.read_batch(more_manifest.batch_id, "fit_records")
    finally:
        env.lab.cmd("start", "ch-2")
    wait_for(lambda: env.ch2.client.command("SELECT 1"))
    wait_for(lambda: projection.import_batch(term, more_manifest.batch_id), seconds=90)
    rebuilt = ReplicatedHistory(env.archive, new_generation(), replica_map, quorum=2)
    rebuilt.bootstrap()
    assert wait_for(lambda: rebuilt.import_batch(term, manifest.batch_id), seconds=90) == checksum
    assert rebuilt.read_batch(manifest.batch_id, "fit_records") == projection.read_batch(manifest.batch_id, "fit_records")
    return dict(real_ceph=env.lab.cmd("exec", "-T", "rgw", "ceph", "--version"), fixed_object_version=True, exact_hash=True, manifest_conflict_rejected=True,
                rgw_osd_mon_unavailability_rejects_writes=True, orphan_not_committed=True,
                clickhouse_replicas=2, keeper=1, replica_query_switch=True,
                replica_loss_not_queryable=True, rebuilt_projection_equal=True)
