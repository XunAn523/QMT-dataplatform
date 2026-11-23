"""Fail-closed read-only gate for an inactive realtime blue/green slot."""

from __future__ import annotations

import argparse
import json
import subprocess
from pathlib import Path
from urllib.request import Request, urlopen

from realtime.control_plane import probe_owner_guard, psycopg_connection_factory
from realtime.deployment import BlueGreenError, evaluate_candidate, load_candidate


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--expected-commit", required=True)
    parser.add_argument("--dsn-file", type=Path, required=True)
    parser.add_argument("--source-profile-ref", required=True)
    parser.add_argument(
        "--metrics-url", default="http://127.0.0.1:9108/metrics"
    )
    args = parser.parse_args(argv)
    try:
        candidate = load_candidate(args.manifest)
        if candidate.release_commit != args.expected_commit:
            raise BlueGreenError("candidate commit differs from the operator command")
        if args.metrics_url != "http://127.0.0.1:9108/metrics":
            raise BlueGreenError("candidate metrics URL must remain loopback-only")
        health = tuple(_get_json(url) for url in candidate.health_urls)
        metrics = _get_text(args.metrics_url)
        active_units = {
            unit
            for unit in candidate.systemd_units
            if subprocess.run(
                ("systemctl", "is-active", "--quiet", unit),
                check=False,
                timeout=5,
            ).returncode
            == 0
        }
        dsn = _secret_text(args.dsn_file)
        owner = probe_owner_guard(
            psycopg_connection_factory(dsn),
            source_id="qmt",
            source_profile_ref=args.source_profile_ref,
        )
        evaluate_candidate(
            candidate,
            health_documents=health,
            active_units=active_units,
            metrics_text=metrics,
            owner=owner,
        )
    except (OSError, ValueError, subprocess.SubprocessError, BlueGreenError) as error:
        print(f"QMT_BLUE_GREEN_CANDIDATE=FAIL reason={error}")
        return 1
    except Exception as error:  # pragma: no cover - deployment driver failures.
        print(
            "QMT_BLUE_GREEN_CANDIDATE=FAIL "
            f"reason=unexpected-{type(error).__name__}"
        )
        return 1
    print(
        "QMT_BLUE_GREEN_CANDIDATE=PASS "
        f"color={candidate.color} commit={candidate.release_commit} "
        f"upstream={candidate.upstream_snippet}"
    )
    return 0


def _get_text(url: str) -> str:
    request = Request(url, headers={"User-Agent": "data-platform-deployment-gate/1"})
    with urlopen(request, timeout=3) as response:
        if response.status != 200:
            raise BlueGreenError("candidate HTTP probe was not successful")
        body = response.read(2_097_153)
    if len(body) > 2_097_152:
        raise BlueGreenError("candidate HTTP probe exceeded its bound")
    return body.decode("utf-8")


def _get_json(url: str) -> dict[str, object]:
    try:
        document = json.loads(_get_text(url))
    except (UnicodeError, json.JSONDecodeError) as error:
        raise BlueGreenError("candidate health response is invalid JSON") from error
    if not isinstance(document, dict):
        raise BlueGreenError("candidate health response must be an object")
    return document


def _secret_text(path: Path) -> str:
    if not path.is_absolute() or not path.is_file():
        raise BlueGreenError("control-plane DSN file must be an existing absolute file")
    value = path.read_text(encoding="utf-8").strip()
    if not value or "\x00" in value or "\n" in value or "\r" in value:
        raise BlueGreenError("control-plane DSN file is invalid")
    return value


if __name__ == "__main__":
    raise SystemExit(main())
