#!/usr/bin/env python3
"""Persist realtime failures and optionally deliver them to a guarded webhook."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import socket
import subprocess
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import parse_qs, urlsplit


UNIT = re.compile(r"[A-Za-z0-9_.@:-]+")


def _canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


def _last_hash(root: Path) -> str | None:
    for path in sorted(root.glob("*.jsonl"), reverse=True):
        try:
            lines = path.read_bytes().splitlines()
            value = json.loads(lines[-1]).get("alert_sha256") if lines else None
        except (OSError, ValueError, json.JSONDecodeError):
            continue
        if isinstance(value, str) and len(value) == 64:
            return value
    return None


def persist_alert(root: Path, body: dict[str, object]) -> str:
    root.mkdir(parents=True, exist_ok=True, mode=0o750)
    chained = {**body, "previous_alert_sha256": _last_hash(root)}
    digest = hashlib.sha256(_canonical(chained)).hexdigest()
    document = {**chained, "alert_sha256": digest}
    path = root / f"{str(body['observed_at_utc'])[:10]}.jsonl"
    descriptor = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o640)
    try:
        os.write(descriptor, _canonical(document) + b"\n")
        os.fsync(descriptor)
    finally:
        os.close(descriptor)
    return digest


def _webhook_url(path: Path) -> str | None:
    if not path.exists():
        return None
    if (
        path.is_symlink()
        or not path.is_file()
        or (os.name == "posix" and path.stat().st_mode & 0o077)
    ):
        raise RuntimeError("alert webhook file must be a private regular file")
    value = path.read_text(encoding="utf-8").strip()
    if not value:
        return None
    parsed = urlsplit(value)
    if (
        parsed.scheme == "https"
        and parsed.netloc == "qyapi.weixin.qq.com"
        and parsed.path == "/cgi-bin/webhook/send"
        and not parsed.fragment
        and set(parse_qs(parsed.query)) == {"key"}
        and len(parse_qs(parsed.query)["key"]) == 1
    ):
        return value
    if parsed.scheme == "http" and parsed.hostname in {"127.0.0.1", "::1", "localhost"}:
        return value
    raise RuntimeError("alert webhook must use WeCom HTTPS or loopback HTTP")


def wecom_payload(body: dict[str, object]) -> dict[str, object]:
    """Allowlist bounded status fields; never send journals, URLs or credentials."""
    def safe(value: object, limit: int = 128) -> str:
        return re.sub(r"[^A-Za-z0-9_.@:+-]", "_", str(value))[:limit]

    test = body.get("notification_kind") == "deployment_test"
    lines = [
        "[Data Platform] " + ("DEPLOYMENT TEST (not a fault)" if test else "REALTIME ALERT"),
        "time=" + safe(body.get("observed_at_utc", "unknown")),
        "host=" + safe(body.get("host", "unknown")),
        "unit=" + safe(body.get("unit", "unknown")),
    ]
    properties = body.get("properties", {})
    if isinstance(properties, dict):
        for key in ("ActiveState", "SubState", "Result", "ExecMainStatus", "MainPID", "NRestarts"):
            if key in properties:
                lines.append(key + "=" + safe(properties[key], 64))
    return {"msgtype": "text", "text": {"content": "\n".join(lines)}}


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise RuntimeError("alert webhook redirects are forbidden")


def deliver_webhook(url: str, body: dict[str, object]) -> None:
    request = urllib.request.Request(
        url,
        data=_canonical(wecom_payload(body)),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    opener = urllib.request.build_opener(_NoRedirect())
    with opener.open(request, timeout=5) as response:  # noqa: S310
        if response.status < 200 or response.status >= 300:
            raise RuntimeError("alert webhook returned a non-success status")
        result = response.read(4097)
        if len(result) > 4096:
            raise RuntimeError("alert webhook response exceeds limit")
        try:
            document = json.loads(result)
        except (ValueError, UnicodeDecodeError):
            raise RuntimeError("alert webhook returned invalid JSON") from None
        if (
            not isinstance(document, dict)
            or type(document.get("errcode")) is not int
            or document["errcode"] != 0
        ):
            raise RuntimeError("WeCom rejected alert delivery")


def _unit_properties(unit: str) -> dict[str, str]:
    output = subprocess.run(
        (
            "systemctl",
            "show",
            unit,
            "--property=ActiveState,SubState,Result,ExecMainStatus,MainPID,NRestarts",
        ),
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    return dict(line.split("=", 1) for line in output.splitlines())


def _journal_tail(unit: str) -> list[str]:
    output = subprocess.run(
        ("journalctl", "-u", unit, "-n", "25", "--no-pager", "-o", "cat"),
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    return [line[:2048] for line in output.splitlines()[-25:]]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--unit", required=True)
    parser.add_argument("--test-notification", action="store_true")
    parser.add_argument(
        "--state-root",
        type=Path,
        default=Path("/var/lib/data-platform/realtime/alerts"),
    )
    parser.add_argument(
        "--webhook-url-file",
        type=Path,
        default=Path("/etc/data-platform/realtime/alert-webhook-url"),
    )
    args = parser.parse_args()
    if UNIT.fullmatch(args.unit) is None:
        parser.error("unit name is invalid")

    observed = datetime.now(timezone.utc).isoformat()
    body: dict[str, object] = {
        "version": "data_platform_realtime_alert.v1",
        "observed_at_utc": observed,
        "host": socket.gethostname(),
        "unit": args.unit,
        "severity": "info" if args.test_notification else "critical",
        "notification_kind": "deployment_test" if args.test_notification else "failure",
        "properties": _unit_properties(args.unit),
        "journal_tail": [] if args.test_notification else _journal_tail(args.unit),
    }
    exit_code = 0
    try:
        url = _webhook_url(args.webhook_url_file)
        if url is None:
            body["delivery"] = "local_only"
        else:
            deliver_webhook(url, body)
            body["delivery"] = "webhook_delivered"
    except Exception as error:  # Delivery failure must itself remain durable.
        body["delivery"] = "webhook_failed"
        body["delivery_error_type"] = type(error).__name__
        exit_code = 1
    digest = persist_alert(args.state_root, body)
    print(json.dumps({"alert_sha256": digest, "delivery": body["delivery"], "unit": args.unit}))
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
