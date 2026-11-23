"""Generate OpenAPI without connecting to PostgreSQL."""
import json
from pathlib import Path

from .service import create_app


def main():
    root = Path(__file__).resolve().parent
    spec = create_app("dbname=not_connected").openapi()
    (root / "openapi.json").write_text(json.dumps(spec, ensure_ascii=False, indent=2) + "\n", encoding="utf-8", newline="\n")


if __name__ == "__main__":
    main()
