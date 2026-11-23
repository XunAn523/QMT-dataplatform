"""Export OpenAPI without connecting to ClickHouse."""
import json
from pathlib import Path

from .clickhouse import ClickHouseConfig
from .service import create_app


class _OfflineClient:
    def query(self, statement, params):
        raise AssertionError("OpenAPI export must not query ClickHouse")

    def close(self):
        pass


def main() -> None:
    root = Path(__file__).resolve().parent
    config = ClickHouseConfig("http://127.0.0.1:8123", "qmt_history_dev", "offline", "offline")
    spec = create_app(config, client=_OfflineClient()).openapi()
    (root / "openapi.json").write_text(
        json.dumps(spec, ensure_ascii=False, indent=2) + "\n", encoding="utf-8", newline="\n")


if __name__ == "__main__":
    main()
