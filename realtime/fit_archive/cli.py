"""Standalone recorder and history operations for the native offline L2 lane."""

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path

from .history import TABLES, ClickHouse, History
from .local import LocalArchive
from .records import MAX_BYTES, MAX_ROWS, ArchiveError, canonical, digest, fit, stream


def capture(local, executable, source, *, run, shard):
    engine = json.loads(subprocess.check_output([executable, "--version"]))["source_hash"]
    if any(batch["run"] == run and batch["shard"] == shard for batch in local.batches()):
        raise ArchiveError("new replay requires a new run ID")
    count, rows, used = 0, [], 2
    with subprocess.Popen([executable, "--fit-archive-trace"], stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE) as child:
        try:
            while line := source.readline(MAX_BYTES + 1):
                if len(line) > MAX_BYTES:
                    raise ArchiveError("replay input exceeds frame limit")
                request = json.loads(line)
                if count == 0:
                    if request["op"] != "configure":
                        raise ArchiveError("offline replay must begin with configuration")
                    meta = stream(run, shard, request["day"], digest(request), engine)
                elif request["op"] in {"configure", "restart"}:
                    raise ArchiveError("new engine lifecycle requires a new capture run")
                child.stdin.write(canonical(request) + b"\n")
                child.stdin.flush()
                response = child.stdout.readline(4 * MAX_BYTES + 1)
                if not response.endswith(b"\n"):
                    raise ArchiveError("native response missing or too large")
                count += 1
                row = fit(meta, count, request, json.loads(response))
                size = len(canonical(row)) + 1
                if size + 2 > MAX_BYTES:
                    raise ArchiveError("native decision exceeds archive group limit")
                if rows and (len(rows) == MAX_ROWS or used + size > MAX_BYTES):
                    local.append(rows)
                    rows, used = [], 2
                rows.append(row)
                used += size
            child.stdin.close()
            if child.wait(timeout=15) != 0 or not count:
                raise ArchiveError("native replay failed or input was empty")
            if rows:
                local.append(rows)
            local.seal(run, shard, count)
            return dict(stream=meta, generated=count, local_durable=count)
        except BaseException:
            child.kill()
            raise


def parser():
    options = argparse.ArgumentParser(description=__doc__)
    options.add_argument("--root", type=Path, required=True)
    commands = options.add_subparsers(dest="command", required=True)
    replay = commands.add_parser("capture")
    replay.add_argument("--exe", required=True)
    replay.add_argument("--input", required=True, type=Path)
    replay.add_argument("--run", required=True)
    replay.add_argument("--shard", required=True)
    for name in ("recover", "archive", "compact", "collect-retired", "import", "rebuild", "usage"):
        commands.add_parser(name)
    snapshot = commands.add_parser("snapshot")
    snapshot.add_argument("--profile", required=True)
    for field in ("day", "run", "symbol"):
        snapshot.add_argument("--" + field)
    snapshot.add_argument("--lease-seconds", type=int, default=300)
    for name in ("page", "export"):
        query = commands.add_parser(name)
        query.add_argument("token")
        query.add_argument("--table", default="book_outputs", choices=TABLES[1:4])
        query.add_argument("--limit", type=int, default=100)
        query.add_argument("--after", type=json.loads)
    commands.add_parser("release").add_argument("token")
    commands.add_parser("prune-journal").add_argument("--before", type=int, required=True)
    expire = commands.add_parser("expire")
    expire.add_argument("--trading-day-before", required=True)
    expire.add_argument("--created-before", type=int, required=True)
    return options


def main():
    from realtime.async_storage.legacy_boundary import RetiredStorage
    raise RetiredStorage('legacy archive CLI retired; use native/PG history API and realtime.async_storage administration')
    args = parser().parse_args()
    local = LocalArchive(args.root)
    if args.command == "capture":
        local.recover()
        with args.input.open("rb") as source:
            result = capture(local, args.exe, source, run=args.run, shard=args.shard)
    elif args.command == "recover":
        result = {"adopted": local.recover()}
    elif args.command == "usage":
        result = local.usage()
    elif args.command == "prune-journal":
        result = {"pruned": local.prune_journal(before=args.before)}
    elif args.command == "archive":
        result = {"archived": local.archive_pending()}
    elif args.command == "compact":
        result = {"compacted_ranges": local.compact()}
    elif args.command == "collect-retired":
        result = {"deleted_files": local.collect_retired()}
    else:
        target = ClickHouse(
            host=os.environ.get("QMT_FIT_CH_HOST", "127.0.0.1"),
            port=int(os.environ.get("QMT_FIT_CH_PORT", "8123")),
            username=os.environ.get("QMT_FIT_CH_USER", "default"),
            password=os.environ.get("QMT_FIT_CH_PASSWORD", ""),
            secure=os.environ.get("QMT_FIT_CH_SECURE") == "1",
        )
        history = History(local, target)
        try:
            if args.command == "import":
                history.initialize()
                batches = [b for b in local.batches() if b["parquet_sha"] and not b["expired"]]
                for batch in batches:
                    history.ingest(batch["id"])
                result = {"verified": len(batches)}
            elif args.command == "rebuild":
                result = {"generation": history.rebuild()}
            elif args.command == "snapshot":
                result = history.snapshot(profile=args.profile, day=args.day, run=args.run,
                                          symbol=args.symbol, lease_seconds=args.lease_seconds)
            elif args.command == "release":
                history.release(args.token)
                result = {"released": args.token}
            elif args.command == "expire":
                result = {"expired": history.expire(trading_day_before=args.trading_day_before,
                                                    created_before=args.created_before)}
            else:
                after = args.after
                while True:
                    result = history.page(args.token, table=args.table, after=after, limit=args.limit)
                    if args.command == "page":
                        break
                    for row in result["rows"]:
                        print(canonical(row).decode("ascii"))
                    after = result["after"]
                    if after is None:
                        return
        finally:
            target.close()
    print(canonical(result).decode("ascii"))


if __name__ == "__main__":
    try:
        main()
    except (ArchiveError, OSError, ValueError) as error:
        print(error, file=sys.stderr)
        sys.exit(1)
