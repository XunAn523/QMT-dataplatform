"""Write a small offline P5 demo profile with pinned provider facts."""

import argparse
from pathlib import Path
from uuid import uuid4

from realtime.fit_archive.records import canonical
from test_standalone import profile


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--clickhouse-port", required=True, type=int)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    if any(args.output.iterdir()):
        raise ValueError("demo requires an empty directory")
    value = profile(args.output, port=args.clickhouse_port)
    value["clickhouse"]["database"] = "data_platform_realtime_it_" + uuid4().hex
    config = args.output / "standalone.json"
    config.write_bytes(canonical(value) + b"\n")
    print(config.resolve())


if __name__ == "__main__":
    main()
