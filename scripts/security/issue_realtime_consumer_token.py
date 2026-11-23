#!/usr/bin/env python3
"""Issue one short-lived, finite-entitlement realtime consumer JWT."""

from __future__ import annotations

import argparse
import base64
import hashlib
import hmac
import json
import os
import time
from pathlib import Path


def _encode(value: object) -> str:
    payload = json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
    return base64.urlsafe_b64encode(payload).rstrip(b"=").decode("ascii")


def issue_token(
    *,
    secret: bytes,
    issuer: str,
    audience: str,
    subject: str,
    mtls_subject: str,
    ttl_seconds: int,
    now: int,
) -> str:
    if len(secret) < 32 or not all((issuer, audience, subject, mtls_subject)):
        raise ValueError("consumer token inputs are invalid")
    if not 60 <= ttl_seconds <= 86_400:
        raise ValueError("consumer token lifetime must be between 60 seconds and 24 hours")
    header = _encode({"alg": "HS256", "typ": "JWT"})
    claims = _encode(
        {
            "iss": issuer,
            "aud": audience,
            "sub": subject,
            "mtls_sub": mtls_subject,
            "nbf": now - 5,
            "exp": now + ttl_seconds,
            "sources": ["qmt"],
            "streams": ["raw", "l2-book", "bars"],
            "symbols": None,
            "max_depth": 10,
            "periods": ["1m", "5m", "15m", "30m", "60m"],
        }
    )
    signed = f"{header}.{claims}".encode("ascii")
    signature = base64.urlsafe_b64encode(
        hmac.new(secret, signed, hashlib.sha256).digest()
    ).rstrip(b"=")
    return f"{header}.{claims}.{signature.decode('ascii')}"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--secret-file", type=Path, required=True)
    parser.add_argument("--issuer", required=True)
    parser.add_argument("--audience", required=True)
    parser.add_argument("--subject", required=True)
    parser.add_argument("--mtls-subject", required=True)
    parser.add_argument("--ttl-seconds", type=int, default=3600)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.output.exists():
        parser.error("refusing to overwrite an existing consumer token")
    secret = args.secret_file.read_bytes().strip()
    token = issue_token(
        secret=secret,
        issuer=args.issuer,
        audience=args.audience,
        subject=args.subject,
        mtls_subject=args.mtls_subject,
        ttl_seconds=args.ttl_seconds,
        now=int(time.time()),
    )
    descriptor = os.open(args.output, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        os.write(descriptor, token.encode("ascii") + b"\n")
        os.fsync(descriptor)
    finally:
        os.close(descriptor)
    print("REALTIME_CONSUMER_TOKEN=ISSUED")
    print(f"SUBJECT={args.subject}")
    print(f"TTL_SECONDS={args.ttl_seconds}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
