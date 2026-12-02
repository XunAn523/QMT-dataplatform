"""Run a bounded partition or whole-universe offline reduction."""

import argparse
import json
import os
from pathlib import Path

from realtime.fit_archive.records import canonical, digest
from .offline import Job, Results, compute, reduce
from .ports import archive_port
from .postgres import Postgres
from .wire import Conflict


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--job", required=True, type=Path)
    parser.add_argument("--node", required=True)
    parser.add_argument("partition", help="partition name or merge")
    args = parser.parse_args()
    config = json.loads(args.config.read_text(encoding="utf-8"))
    spec = json.loads(args.job.read_text(encoding="utf-8"))
    job = Job(tuple(spec["manifest"]), tuple(spec["universe"]), tuple(spec["warmup"]),
              tuple(spec["days"]), spec["window"])
    partitions = spec["partitions"]
    owners = [symbol for symbols in partitions.values() for symbol in symbols]
    if "merge" in partitions or sorted(owners) != sorted(job.universe):
        raise Conflict("offline assignment must cover the whole universe exactly once")
    store = Postgres(os.environ["QMT_CLUSTER_DSN"], None, synchronous_standbys=config["synchronous_standbys"])
    results = Results(store)
    assignment = digest(partitions)
    with results.slot(args.node, **config["offline_budget"]):
        if args.partition == "merge":
            rows = reduce(job, [results.get(job, f"{assignment}:{name}") for name in sorted(partitions)])
        else:
            archive = archive_port(store, config["archive"])

            def load(batch):
                manifest = archive.lookup(batch)
                if manifest is None or manifest.profile != spec["profile"]:
                    raise Conflict("missing pinned manifest or a mismatched production profile")
                return manifest, archive.read(manifest)

            rows = compute(job, partitions[args.partition], load)
        checksum = results.put(job, f"{assignment}:{args.partition}", rows)
    print(canonical({"job": job.key, "assignment": assignment, "rows": len(rows), "sha256": checksum}).decode("ascii"))


if __name__ == "__main__":
    main()
