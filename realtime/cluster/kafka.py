"""Kafka transport using librdkafka and explicit replay cursors."""

from dataclasses import dataclass
from enum import Enum
from time import monotonic
from uuid import uuid4

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, ConfigResource, ResourceType

from realtime.fit_archive.records import identifier, sha
from .wire import Conflict, Event, integer


class Status(Enum):
    CONFIRMED = "Confirmed"
    REJECTED = "Rejected"
    UNKNOWN = "Unknown"


@dataclass(frozen=True)
class Delivery:
    status: Status
    offset: int | None = None
    reason: str | None = None


@dataclass(frozen=True)
class Received:
    event: Event
    next_offset: int
    wire: bytes


@dataclass(frozen=True)
class LogPolicy:
    replicas: int
    min_isr: int
    retention_ms: int

    def __post_init__(self):
        if not 2 <= integer(self.min_isr) <= integer(self.replicas):
            raise ValueError("replicated ingress requires at least two in-sync replicas")
        integer(self.retention_ms)


class KafkaBus:
    """One ingress writer per stream. A timed-out delivery seals that stream until exact retry."""

    def __init__(self, config, topic, route, policy, *, l1=False, timeout=5):
        self.topic = identifier(topic)
        self.route = route
        self.l1 = l1
        self.config = dict(config)
        self._validate(policy, timeout)
        self.timeout = timeout
        self.producer = Producer({
            **self.config, "enable.idempotence": True, "acks": "all",
            "compression.type": "lz4", "max.in.flight.requests.per.connection": 5,
            "message.timeout.ms": int(timeout * 1000), "queue.buffering.max.messages": 4096,
        })
        self._streams = {}

    def _validate(self, policy, timeout):
        admin = AdminClient(self.config)
        metadata = admin.list_topics(timeout=timeout).topics.get(self.topic)
        partitions = 1 if self.l1 else self.route.partitions
        if (not metadata or metadata.error or set(metadata.partitions) != set(range(partitions))
                or any(len(p.replicas) != policy.replicas for p in metadata.partitions.values())):
            raise Conflict("topic partition or replica contract differs")
        resource = ConfigResource(ResourceType.TOPIC, self.topic)
        cfg = admin.describe_configs([resource], request_timeout=timeout)[resource].result(timeout)
        retention = int(cfg["retention.ms"].value)
        if (int(cfg["min.insync.replicas"].value) != policy.min_isr
                or cfg["cleanup.policy"].value != "delete"
                or cfg["unclean.leader.election.enable"].value != "false"
                or retention != -1 and retention < policy.retention_ms):
            raise Conflict("topic durability or retention contract differs")

    def send(self, event):
        event.check_route(self.route, l1=self.l1)
        wire = event.encode()
        identity = sha(wire)
        state = self._streams.get(event.partition)
        if state is not None:
            epoch, last, pending = state
            if (event.source_epoch != epoch or event.ordinal != last + 1
                    or pending is not None and pending != identity):
                raise Conflict("writer order or unknown delivery requires exact retry")
        results = []
        try:
            self.producer.produce(self.topic, value=wire, key=event.origin.key.encode("ascii"),
                                  partition=event.partition, on_delivery=lambda err, msg: results.append((err, msg)))
        except BufferError:
            return Delivery(Status.REJECTED, reason="queue_full")
        self._streams[event.partition] = (event.source_epoch, event.ordinal - 1, identity)
        deadline = monotonic() + self.timeout + 0.5
        while not results and monotonic() < deadline:
            self.producer.poll(max(0, deadline - monotonic()))
        if not results:
            return Delivery(Status.UNKNOWN, reason="callback_deadline")
        if results[0][0] is not None:
            return Delivery(Status.UNKNOWN, reason=results[0][0].name())
        offset = results[0][1].offset()
        self._streams[event.partition] = (event.source_epoch, event.ordinal, None)
        return Delivery(Status.CONFIRMED, offset)

    def replay(self, partition, offset, prefix):
        return Replay(self, partition, offset, prefix)


class Replay:
    def __init__(self, bus, partition, offset, prefix):
        self.bus = bus
        if integer(partition, 0) >= (1 if bus.l1 else bus.route.partitions):
            raise ValueError("invalid replay partition")
        integer(offset, 0)
        self.partition, self.next_offset, self.prefix = partition, offset, prefix
        self._pending = None
        self._failed = False
        self.consumer = Consumer({
            **bus.config, "group.id": f"qmt-explicit-{uuid4().hex}",
            "enable.auto.commit": False, "enable.auto.offset.store": False,
            "auto.offset.reset": "error", "isolation.level": "read_committed",
        })
        tp = TopicPartition(bus.topic, partition, offset)
        try:
            low, high = self.consumer.get_watermark_offsets(tp, timeout=bus.timeout)
            if not low <= offset <= high:
                raise Conflict("stored Kafka offset outside retention or committed log")
            self.consumer.assign([tp])
        except BaseException:
            self.consumer.close()
            raise

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.consumer.close()

    def poll(self, timeout=1):
        if self._failed or self._pending is not None:
            raise Conflict("replay must recover or confirm the pending effect")
        deadline = monotonic() + timeout
        while (budget := deadline - monotonic()) > 0:
            msg = self.consumer.poll(budget)
            if msg is None:
                return None
            try:
                if msg.error() or msg.offset() < self.next_offset or msg.partition() != self.partition:
                    raise Conflict("Kafka read error, expired offset or unexpected partition")
                wire = msg.value()
                event = Event.decode(wire)
                event.check_route(self.bus.route, l1=self.bus.l1)
                if event.partition != self.partition or msg.key() != event.origin.key.encode("ascii"):
                    raise Conflict("Kafka key, partition or event identity differs")
                if not self.prefix.check(event, wire):
                    self.next_offset = msg.offset() + 1
                    continue
                self._pending = Received(event, msg.offset() + 1, wire)
                return self._pending
            except Conflict:
                self._failed = True
                raise
        return None

    def confirm(self, received):
        if self._pending is None or received is not self._pending:
            raise Conflict("effect confirmation must match the pending fact")
        self.prefix.advance(received.event, received.wire)
        self.next_offset = received.next_offset
        self._pending = None


class FencedIngress:
    """Only the trusted ingress service holds broker credentials in cluster mode."""

    def __init__(self, store, bus):
        self.store = store
        self.bus = bus

    def send(self, term, event):
        if (term.source_epoch, term.route_epoch, term.profile) != (
                event.source_epoch, event.route_epoch, event.profile):
            raise Conflict("event source or route epoch differs from the active ingress term")
        with self.store.guard(term, write=False):
            return self.bus.send(event)
