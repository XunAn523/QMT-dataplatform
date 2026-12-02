"""Trusted cluster-host entry points for P8 compute, control and replay ingress."""

from argparse import ArgumentParser
from collections import defaultdict
from contextlib import ExitStack
from dataclasses import asdict
import json
import os
from pathlib import Path
import sys

from realtime.fit_archive.records import canonical, digest
from realtime.standalone.native import NativeProcess
from .coordination import Coordinator, Etcd
from .kafka import FencedIngress, KafkaBus, LogPolicy, Status
from .l2_partition import L2Planner, Placement
from .postgres import Postgres
from .wire import Conflict, Event, Origin, Route
from .worker import Worker, open_engine


class UnconfirmedDelivery(Conflict):
    """Only the same dispatch step may be retried."""


class Dispatcher:
    def __init__(self, bus, store, term, planner=None):
        self.bus, self.term, self.planner = bus, term, planner
        self.ingress = FencedIngress(store, bus)
        self.ordinals = defaultdict(int)
        self.completed = 0
        self.pending = None

    def send(self, origin, request):
        for attempt in range(3):
            try:
                return self.submit(origin, request)
            except UnconfirmedDelivery:
                if attempt == 2:
                    raise

    def submit(self, origin, request):
        symbol = request.get("input", {}).get("symbol") or request.get("symbol")
        step = self.completed + 1
        identity = digest([asdict(origin), request])
        if self.pending is None:
            if self.bus.l1:
                plan, bundles = None, {0: None}
            else:
                plan, bundles = self.planner.plan(request)
            self.pending = (identity, plan, bundles, {})
        pending, plan, bundles, delivered = self.pending
        if pending != identity:
            raise Conflict("unconfirmed ingress step requires an exact retry")
        for shard, actions in sorted(bundles.items()):
            if shard in delivered:
                continue
            kind = "l1" if self.bus.l1 and symbol else "barrier"
            value = request if self.bus.l1 else {"step": step, "actions": actions}
            event = Event(origin, symbol if kind == "l1" else None, kind, shard,
                          self.ordinals[shard] + 1, self.term.source_epoch, self.term.route_epoch,
                          self.term.profile, canonical(value))
            reply = self.ingress.send(self.term, event)
            if reply.status is not Status.CONFIRMED:
                raise UnconfirmedDelivery(f"step {step}, shard {shard}: {reply.status.value} {reply.reason or ''}")
            self.ordinals[shard] += 1
            delivered[shard] = reply.offset
        self.completed = step
        self.pending = None
        return plan, bundles, delivered


def read_config(path):
    cfg = json.loads(Path(path).read_text(encoding="utf-8"))
    if cfg.get("local_delivery", {}).get("enabled"):
        raise ValueError("cluster local delivery is not fenced or accepted; standalone only")
    route = Route(**cfg["route"])
    placement = Placement(route, tuple(cfg["owners"]), cfg["per_node"])
    return cfg, route, placement


def envelope(value):
    print(canonical(value).decode("ascii"), flush=True)


def main():
    cli = ArgumentParser()
    cli.add_argument("--config", required=True)
    cli.add_argument("--lane", choices=["l1", "l2"], required=True)
    cli.add_argument("--node", required=True)
    cli.add_argument("--partition", type=int, default=0)
    commands = cli.add_subparsers(dest="command", required=True)
    claim = commands.add_parser("claim")
    claim.add_argument("--replace-epoch", type=int)
    claim.add_argument("--ttl", type=int, default=120)
    commands.add_parser("renew")
    worker = commands.add_parser("worker")
    worker.add_argument("--limit", type=int)
    worker.add_argument("--idle-seconds", type=float, default=10)
    worker.add_argument("--stay", action="store_true")
    commands.add_parser("submit")
    args = cli.parse_args()
    cfg, route, placement = read_config(args.config)
    l1 = args.lane == "l1"
    role = cfg[args.lane]
    shard = args.partition
    if l1 and shard != 0:
        raise ValueError("L1 uses one global partition")
    scope = (f"{args.lane}-ingress" if args.command == "submit" or role.get("ingress_scope", False)
             else "l1-global" if l1 else placement.scope(shard))
    if scope.endswith("-ingress"):
        assigned = role["ingress_owner"]
    else:
        assigned = role["owner"] if l1 else placement.owners[shard]
    if args.node != assigned:
        raise Conflict("caller is outside the declared placement")
    with ExitStack() as stack:
        authority = Etcd(cfg["etcd"], cfg["namespace"])
        stack.callback(authority.close)
        store = Postgres(os.environ["QMT_CLUSTER_DSN"], authority,
                         synchronous_standbys=cfg["synchronous_standbys"])
        state = authority.snapshot(scope)
        if args.command == "claim":
            replaced = None
            if args.replace_epoch is not None:
                if state is None or state.term.epoch != args.replace_epoch:
                    raise Conflict("handoff epoch changed")
                replaced = state.term
            term = authority.prepare(scope, args.node, route_epoch=route.epoch,
                                     source_epoch=role["source_epoch"], profile=route.profile,
                                     ttl=args.ttl, replace=replaced)
            coordinator = Coordinator(authority, store)
            coordinator.fence(term)
            coordinator.activate(term)
            envelope({"scope": scope, "epoch": term.epoch})
            return
        if state is None or state.term.owner != args.node:
            raise Conflict("ownership term absent")
        term = state.term
        authority.require(term)
        if args.command == "renew":
            authority.keepalive(term.lease)
            return
        bus = KafkaBus(cfg["kafka"], role["topic"], route, LogPolicy(**cfg["log_policy"]),
                       l1=l1, timeout=cfg.get("kafka_timeout", 12))
        if args.command == "worker":
            engine = open_engine(stack, role, route, shard, l1=l1)
            archive = None
            if "archive" in cfg and not l1:
                from .ports import archive_port
                archive = archive_port(store, cfg["archive"])
            task = Worker(store, bus, term, shard, engine, archive=archive, publish=lambda event, value:
                          envelope({"type": "effect", "ordinal": event.ordinal, "value": value}))
            final = task.consume(role["start_offsets"][shard], limit=args.limit, idle_seconds=args.idle_seconds, stay=args.stay,
                                 on_ready=lambda head: envelope({"type": "ready", "ordinal": head.ordinal}))
            envelope({"type": "checkpoint", "ordinal": final.ordinal, "offset": final.offset, "sha256": final.chain})
            return
        planner = None
        if not l1:
            process = NativeProcess(role["native"], "--fit-service-trace")
            stack.callback(process.close)
            planner = L2Planner(process, route, role["l2"])
        source = Dispatcher(bus, store, term, planner)
        for line in sys.stdin.buffer:
            row = json.loads(line)
            plan, _, offsets = source.send(Origin(**row["origin"]), row["request"])
            envelope({"step": source.completed, "offsets": offsets, "plan_sha256": digest(plan)})


if __name__ == "__main__":
    main()
