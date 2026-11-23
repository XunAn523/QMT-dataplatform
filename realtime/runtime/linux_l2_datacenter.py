"""Own the real Linux xtdatacenter process during a controlled QMT handoff.

Configuration checks never import the vendor package. The real SDK is imported
only by the normal service entry point, after the old QMT source has quiesced.
"""

from __future__ import annotations

import argparse
import importlib
import os
import re
import signal
import socket
import subprocess
import sys
import threading
from dataclasses import dataclass
from pathlib import Path

from realtime.providers.qmt.real_binding import (
    _activate_vendor_site_packages,
    _installed_vendor_release,
)
from realtime.providers.qmt.vendor_identity import (
    VendorRuntimeIdentityError,
    vendor_runtime_sha256,
)
from realtime.runtime.linux_l2_source import QMT_DATACENTER_INIT_PORT, _python_abi


class LinuxL2DatacenterError(RuntimeError):
    """The independent Linux QMT datacenter cannot be started safely."""


def _required(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise LinuxL2DatacenterError(f"{name} is required")
    return value


@dataclass(frozen=True)
class LinuxL2DatacenterConfig:
    sdk_release: str
    python_abi: str
    vendor_site_packages: Path
    vendor_runtime_sha256: str
    host: str
    data_port: int
    previous_source_unit: str

    @classmethod
    def from_environment(cls) -> "LinuxL2DatacenterConfig":
        if _required("DATA_PLATFORM_REALTIME_SOURCE_RUNTIME") != "linux":
            raise LinuxL2DatacenterError("datacenter runtime must be Linux")
        python_abi = _required("DATA_PLATFORM_QMT_PYTHON_ABI")
        if _python_abi() != python_abi:
            raise LinuxL2DatacenterError("QMT Python ABI differs from the approved runtime")
        vendor = Path(_required("DATA_PLATFORM_QMT_VENDOR_SITE_PACKAGES"))
        if not vendor.is_absolute() or not vendor.is_dir():
            raise LinuxL2DatacenterError("vendor site-packages is not an absolute directory")
        resolved_vendor = vendor.resolve()
        expected_sha = _required("DATA_PLATFORM_QMT_VENDOR_RUNTIME_SHA256").lower()
        try:
            actual_sha = vendor_runtime_sha256(resolved_vendor, python_abi)
        except VendorRuntimeIdentityError as error:
            raise LinuxL2DatacenterError("xtquant runtime identity cannot be verified") from error
        if actual_sha != expected_sha:
            raise LinuxL2DatacenterError("xtquant runtime SHA-256 differs from approval")
        host = _required("DATA_PLATFORM_QMT_SDK_HOST")
        if host not in {"127.0.0.1", "::1", "localhost"}:
            raise LinuxL2DatacenterError("datacenter endpoint must remain on loopback")
        try:
            data_port = int(_required("DATA_PLATFORM_QMT_SDK_PORT"))
        except ValueError as error:
            raise LinuxL2DatacenterError("datacenter data port must be an integer") from error
        if not 1 <= data_port < 65535 or data_port == QMT_DATACENTER_INIT_PORT:
            raise LinuxL2DatacenterError(
                "datacenter data port must differ from fixed init port 58609"
            )
        previous_source_unit = _required("DATA_PLATFORM_QMT_PREVIOUS_SOURCE_UNIT")
        if (
            re.fullmatch(r"[A-Za-z0-9_.@:-]+\.service", previous_source_unit) is None
            or previous_source_unit.startswith("data-platform-realtime-")
        ):
            raise LinuxL2DatacenterError("previous source unit identity is invalid")
        return cls(
            sdk_release=_required("DATA_PLATFORM_QMT_SDK_RELEASE"),
            python_abi=python_abi,
            vendor_site_packages=resolved_vendor,
            vendor_runtime_sha256=expected_sha,
            host=host,
            data_port=data_port,
            previous_source_unit=previous_source_unit,
        )

    def require_previous_source_quiesced(self) -> None:
        result = subprocess.run(
            ["systemctl", "is-active", "--quiet", self.previous_source_unit],
            check=False,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        if result.returncode == 0:
            raise LinuxL2DatacenterError("previous QMT source is still active")


def _credential(name: str) -> str:
    directory = Path(_required("CREDENTIALS_DIRECTORY"))
    value = (directory / name).read_text(encoding="utf-8").strip()
    if not value or "\x00" in value or "\n" in value or "\r" in value:
        raise LinuxL2DatacenterError(f"{name} credential is invalid")
    return value


def _serve(config: LinuxL2DatacenterConfig) -> int:
    config.require_previous_source_quiesced()
    _activate_vendor_site_packages()
    if _installed_vendor_release() != config.sdk_release:
        raise LinuxL2DatacenterError("installed xtquant release differs from approval")
    xtdc = importlib.import_module("xtquant.xtdatacenter")
    token = _credential("qmt-token")
    stop = threading.Event()

    def request_stop(_signum: int, _frame: object) -> None:
        stop.set()

    previous_handlers = {
        signum: signal.signal(signum, request_stop)
        for signum in (signal.SIGTERM, signal.SIGINT)
    }
    initialized = False
    try:
        xtdc.set_token(token)
        xtdc.set_index_mirror_enabled(True)
        print("LINUX_L2_DATACENTER_INIT=START", flush=True)
        xtdc.init()
        initialized = True
        print("LINUX_L2_DATACENTER_INIT=PASS", flush=True)
        print(
            f"LINUX_L2_DATACENTER_LISTEN=START port={config.data_port}",
            flush=True,
        )
        result = xtdc.listen(port=(config.data_port, config.data_port + 1))
        actual_port = result[1] if isinstance(result, (tuple, list)) and len(result) > 1 else None
        if actual_port != config.data_port:
            raise LinuxL2DatacenterError("xtdatacenter did not bind the approved data port")
        print(
            f"LINUX_L2_DATACENTER_LISTEN=PASS port={config.data_port}",
            flush=True,
        )
        with socket.create_connection((config.host, config.data_port), timeout=1):
            pass
        print(
            "LINUX_L2_DATACENTER=READY "
            f"host={config.host} data_port={config.data_port} init_port={QMT_DATACENTER_INIT_PORT}",
            flush=True,
        )
        while not stop.wait(1):
            pass
    finally:
        if initialized:
            xtdc.shutdown()
        for signum, handler in previous_handlers.items():
            signal.signal(signum, handler)
    if stop.is_set():
        # The retained production Poller uses the same process-exit boundary:
        # this vendor extension may segfault from its CPython atexit hook after
        # an otherwise successful shutdown. All owned state is already closed.
        print("LINUX_L2_DATACENTER_SHUTDOWN=PASS", flush=True)
        sys.stdout.flush()
        sys.stderr.flush()
        os._exit(0)
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    checks = parser.add_mutually_exclusive_group()
    checks.add_argument("--check", action="store_true")
    checks.add_argument("--check-staged", action="store_true")
    args = parser.parse_args(argv)
    try:
        config = LinuxL2DatacenterConfig.from_environment()
        if args.check_staged:
            print("LINUX_L2_DATACENTER_STAGED_READINESS=PASS")
            print("old_source_quiescence_deferred=true")
            print("sdk_invoked=false")
            return 0
        config.require_previous_source_quiesced()
        if args.check:
            print("LINUX_L2_DATACENTER_CONFIG=PASS")
            print("sdk_invoked=false")
            return 0
        return _serve(config)
    except (LinuxL2DatacenterError, OSError, ValueError) as error:
        print(f"Linux L2 datacenter failed: {error}", file=os.sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
