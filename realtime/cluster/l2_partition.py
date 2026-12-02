"""Placement-independent L2 admission, routed native effects and trace reconstruction."""

from copy import deepcopy
from dataclasses import dataclass

from realtime.fit_archive.records import identifier
from .wire import Conflict, Route


@dataclass(frozen=True)
class Placement:
    route: Route
    owners: tuple[str, ...]
    per_node: int

    def __post_init__(self):
        if self.per_node < 1 or len(self.owners) != self.route.partitions:
            raise ValueError("placement must cover every logical partition")
        for owner in set(self.owners):
            identifier(owner)
            if self.owners.count(owner) > self.per_node:
                raise ValueError("placement exceeds node budget")

    def move(self, shard, owner):
        if not 0 <= shard < self.route.partitions:
            raise ValueError("unknown logical shard")
        owners = list(self.owners)
        owners[shard] = owner
        return Placement(self.route, tuple(owners), self.per_node)

    def scope(self, shard):
        if not 0 <= shard < self.route.partitions:
            raise ValueError("unknown logical shard")
        return f"l2-{shard}"


def configure(process, config, *, route=None, shard=None, run=None):
    cfg = deepcopy(config)
    if route is not None:
        symbols = cfg["policy"]["symbols"]
        cfg["policy"]["symbols"] = [symbol for symbol in symbols if route.partition(symbol) == shard]
        cfg["policy"]["price_ticks"] = {k: v for k, v in cfg["policy"]["price_ticks"].items()
                                       if k in cfg["policy"]["symbols"]}
        cfg["limits"]["max_symbols"] = len(cfg["policy"]["symbols"])
        if not cfg["limits"]["max_symbols"]:
            raise ValueError("empty shard has no native worker")
    if run is not None:
        cfg["book_epoch"] = run
    if process.call(cfg)["result"] is not True:
        raise Conflict("L2 native configuration rejected")


class L2Planner:
    def __init__(self, process, route, config):
        configure(process, config)
        self.process = process
        self.route = route
        self.symbols = config["policy"]["symbols"]
        self.order = {symbol: i for i, symbol in enumerate(self.symbols)}
        self.active = tuple(sorted({route.partition(symbol) for symbol in self.symbols}))

    def plan(self, request):
        kind = request["op"]
        if kind not in {"ingest", "gap", "clear"}:
            raise ValueError("L2 source needs an ordered fact or business control")
        response = self.process.call(dict(request, op="cluster_plan", kind=kind))
        plan = response["result"]
        bundles = {}
        if response["error"] is not None:
            return response, bundles
        action_id = 0

        def send(symbol, values):
            nonlocal action_id
            targets = self.active if symbol is None else (self.route.partition(symbol),)
            for shard in targets:
                if shard in self.active:
                    bundles.setdefault(shard, []).append((action_id, dict(values, op="cluster_execute")))
            action_id += 1

        for gap in plan["gaps"]:
            send(gap["symbol"], dict(gap, kind="gap"))
        if plan["fit"] or plan["excluded"]:
            raw = request["input"]
            send(raw["symbol"], {"kind": "fit" if plan["fit"] else "excluded", "input": raw})
        if kind == "clear":
            send(None, {"kind": "clear"})
        if not bundles:
            anchor = request.get("input", {}).get("symbol") or request.get("symbol")
            shard = self.route.partition(anchor) if anchor else self.active[0]
            bundles[shard] = []
        return response, bundles

    def combine(self, plan, bundles, replies):
        """Reassemble exact step order, including the global Gap incident order."""
        if plan["error"] is not None:
            return plan
        if set(replies) != set(bundles):
            raise Conflict("incomplete routed step")
        collected = {}
        for shard, entries in bundles.items():
            if len(replies[shard]) != len(entries):
                raise Conflict("native routed response count differs")
            for (index, req), item in zip(entries, replies[shard], strict=True):
                if item["error"] is not None:
                    raise Conflict("routed native worker rejected an admitted operation")
                collected.setdefault(index, []).append((req["kind"], item))
        original = deepcopy(plan["result"]["decision"])
        if original is None:
            return dict(plan, result=None)
        outputs, incidents, fitted = [], [], []
        for index in sorted(collected):
            steps = collected[index]
            kind = steps[0][0]
            if kind == "gap":
                outputs += sorted((row for _, item in steps for row in item["result"]["outputs"]),
                                  key=lambda row: self.order.get(row["symbol"], len(self.order)))
                incidents += sorted((row for _, item in steps for row in item["result"]["incidents"]),
                                    key=lambda row: self.order.get(row["symbol"], len(self.order)))
            if kind == "fit":
                item = steps[0][1]
                original["outcome"] = item["result"]["outcome"]
                outputs += item["result"]["outputs"]
                fitted += item["fitted"]
        original["outputs"] = outputs
        original["incidents"] = incidents + original["incidents"]
        return dict(plan, result=original, fitted=fitted)


class L2Shard:
    def __init__(self, process, route, config, shard, *, run=None):
        configure(process, config, route=route, shard=shard, run=run)
        self.process = process
        self.day = config["day"]
        self.run = run or config["book_epoch"]

    def execute(self, actions):
        if not isinstance(actions, list) or len(actions) > 16:
            raise Conflict("routed action capacity exceeded")
        result = [self.process.call(request) for _, request in actions]
        if any(item["error"] is not None for item in result):
            raise Conflict("native shard stopped on an invalid plan")
        return result
