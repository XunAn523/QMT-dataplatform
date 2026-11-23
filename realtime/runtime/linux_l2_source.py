"""Fail-closed Linux entry point for the manually started L2 service.

The preflight deliberately validates files and immutable identifiers without
importing the vendor package.  The real binding remains owned by role_service
and is imported only after the PostgreSQL owner lease and generation exist.
"""

from __future__ import annotations

import argparse
import hashlib
import os
import re
import socket
import sysconfig
from dataclasses import dataclass
from pathlib import Path

from realtime.providers.qmt.vendor_identity import (
    VendorRuntimeIdentityError,
    vendor_runtime_sha256,
)


PROVIDER_API = "xtquant.xtdata.v1"
BINDING_MODULE = "realtime.providers.qmt.real_binding"
SINGLE_SOURCE_DUAL_OUTPUT_MODE = "single-source-dual-output"
QMT_DATACENTER_INIT_PORT = 58609
SINGLE_SOURCE_APPROVAL_PREFIX = "APPROVE_LINUX_L2_SINGLE_SOURCE_DUAL_OUTPUT_V2"
ENABLE_PREFIX = "ENABLE_LINUX_L2_SOURCE_V1"


class LinuxL2SourceError(RuntimeError):
    """The Linux source configuration is not approved for SDK activation."""


def _required(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise LinuxL2SourceError(f"{name} is required")
    return value


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _python_abi() -> str:
    value = sysconfig.get_config_var("SOABI")
    if isinstance(value, str) and value:
        return value
    # Windows test interpreters do not expose SOABI. This fallback remains a
    # stable test identity; production Linux installation requires real SOABI.
    return f"{os.sys.implementation.cache_tag}-{sysconfig.get_platform()}"


@dataclass(frozen=True)
class LinuxL2SourceConfig:
    profile_id: str
    sdk_release: str
    python_abi: str
    manifest_path: Path
    manifest_sha256: str
    vendor_site_packages: Path
    vendor_runtime_sha256: str
    native_ingress_library: Path
    native_ingress_sha256: str
    sdk_host: str
    sdk_port: int | None
    datacenter_unit: str
    legacy_approval_file: Path
    previous_source_unit: str
    previous_source_pid: int
    previous_source_companion_unit: str
    previous_source_companion_pid: int
    release_commit: str
    enable_marker: Path

    @classmethod
    def from_environment(
        cls, *, require_activation_files: bool = True
    ) -> "LinuxL2SourceConfig":
        if _required("DATA_PLATFORM_REALTIME_SOURCE_RUNTIME") != "linux":
            raise LinuxL2SourceError("source runtime must be linux")
        if _required("DATA_PLATFORM_QMT_BINDING_MODULE") != BINDING_MODULE:
            raise LinuxL2SourceError("Linux L2 binding module is not approved")
        if _required("DATA_PLATFORM_QMT_PROVIDER_API") != PROVIDER_API:
            raise LinuxL2SourceError("Linux L2 provider API is not approved")

        profile_id = _required("DATA_PLATFORM_QMT_PROFILE_ID")
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}", profile_id):
            raise LinuxL2SourceError("source profile identity is invalid")
        sdk_release = _required("DATA_PLATFORM_QMT_SDK_RELEASE")
        python_abi = _required("DATA_PLATFORM_QMT_PYTHON_ABI")
        if python_abi != _python_abi():
            raise LinuxL2SourceError("running Python ABI differs from the approved SDK ABI")
        manifest_path = Path(_required("DATA_PLATFORM_QMT_SUBSCRIPTION_MANIFEST_PATH"))
        manifest_sha256 = _required(
            "DATA_PLATFORM_QMT_SUBSCRIPTION_MANIFEST_SHA256"
        ).lower()
        if (
            len(manifest_sha256) != 64
            or any(character not in "0123456789abcdef" for character in manifest_sha256)
            or not manifest_path.is_absolute()
            or not manifest_path.is_file()
            or _sha256(manifest_path) != manifest_sha256
        ):
            raise LinuxL2SourceError("subscription manifest is missing or its SHA-256 differs")

        vendor_site_packages = Path(_required("DATA_PLATFORM_QMT_VENDOR_SITE_PACKAGES"))
        if not vendor_site_packages.is_absolute() or not vendor_site_packages.is_dir():
            raise LinuxL2SourceError("vendor site-packages must be an existing absolute directory")
        resolved_vendor = vendor_site_packages.resolve()
        if any(
            resolved_vendor == root or root in resolved_vendor.parents
            for root in (Path("/home"), Path("/root"), Path("/run/user"))
        ):
            raise LinuxL2SourceError("vendor site-packages is hidden by ProtectHome")
        vendor_fingerprint = _required(
            "DATA_PLATFORM_QMT_VENDOR_RUNTIME_SHA256"
        ).lower()
        if len(vendor_fingerprint) != 64 or any(
            character not in "0123456789abcdef" for character in vendor_fingerprint
        ):
            raise LinuxL2SourceError("vendor runtime SHA-256 is invalid")
        try:
            actual_vendor_fingerprint = vendor_runtime_sha256(
                resolved_vendor, python_abi
            )
        except VendorRuntimeIdentityError as error:
            raise LinuxL2SourceError("vendor runtime identity cannot be verified") from error
        if actual_vendor_fingerprint != vendor_fingerprint:
            raise LinuxL2SourceError("vendor runtime SHA-256 differs from approval")

        native_ingress = Path(_required("DATA_PLATFORM_QMT_NATIVE_INGRESS_LIBRARY"))
        native_ingress_sha256 = _required(
            "DATA_PLATFORM_QMT_NATIVE_INGRESS_SHA256"
        ).lower()
        if (
            not native_ingress.is_absolute()
            or not native_ingress.is_file()
            or len(native_ingress_sha256) != 64
            or any(character not in "0123456789abcdef" for character in native_ingress_sha256)
            or _sha256(native_ingress) != native_ingress_sha256
        ):
            raise LinuxL2SourceError("native ingress library is missing or its SHA-256 differs")

        sdk_host = os.environ.get("DATA_PLATFORM_QMT_SDK_HOST", "").strip()
        port_text = os.environ.get("DATA_PLATFORM_QMT_SDK_PORT", "").strip()
        if not sdk_host or not port_text:
            raise LinuxL2SourceError("SDK host and port are required for the manual Linux service")
        if sdk_host and sdk_host not in {"127.0.0.1", "::1", "localhost"}:
            raise LinuxL2SourceError("Linux L2 service endpoint must remain on loopback")
        try:
            sdk_port = int(port_text) if port_text else None
        except ValueError as error:
            raise LinuxL2SourceError("SDK port must be an integer") from error
        if sdk_port is not None and not 1 <= sdk_port <= 65535:
            raise LinuxL2SourceError("SDK port is outside the TCP range")
        if sdk_port == QMT_DATACENTER_INIT_PORT:
            raise LinuxL2SourceError(
                "SDK data port must not equal xtdatacenter's fixed 58609 init port"
            )
        datacenter_unit = _required("DATA_PLATFORM_QMT_DATACENTER_UNIT")
        if datacenter_unit != "data-platform-realtime-qmt-datacenter.service":
            raise LinuxL2SourceError("QMT datacenter unit is not approved")

        source_mode = _required("DATA_PLATFORM_QMT_LEGACY_SOURCE_MODE")
        if source_mode != SINGLE_SOURCE_DUAL_OUTPUT_MODE:
            raise LinuxL2SourceError(
                "QMT source must use the single-source dual-output ownership mode"
            )
        previous_source_unit = _required("DATA_PLATFORM_QMT_PREVIOUS_SOURCE_UNIT")
        if (
            re.fullmatch(r"[A-Za-z0-9_.@:-]+\.service", previous_source_unit) is None
            or previous_source_unit == "data-platform-realtime-qmt-source.service"
        ):
            raise LinuxL2SourceError("previous QMT source unit identity is invalid")
        try:
            previous_source_pid = int(
                _required("DATA_PLATFORM_QMT_PREVIOUS_SOURCE_PID")
            )
        except ValueError as error:
            raise LinuxL2SourceError("previous QMT source PID must be an integer") from error
        if previous_source_pid <= 0:
            raise LinuxL2SourceError("previous QMT source PID must be positive")
        previous_source_companion_unit = _required(
            "DATA_PLATFORM_QMT_PREVIOUS_SOURCE_COMPANION_UNIT"
        )
        if (
            re.fullmatch(
                r"[A-Za-z0-9_.@:-]+\.service", previous_source_companion_unit
            )
            is None
            or previous_source_companion_unit == previous_source_unit
            or previous_source_companion_unit.startswith("data-platform-realtime-")
        ):
            raise LinuxL2SourceError("previous QMT companion unit identity is invalid")
        try:
            previous_source_companion_pid = int(
                _required("DATA_PLATFORM_QMT_PREVIOUS_SOURCE_COMPANION_PID")
            )
        except ValueError as error:
            raise LinuxL2SourceError(
                "previous QMT companion PID must be an integer"
            ) from error
        if previous_source_companion_pid <= 0:
            raise LinuxL2SourceError("previous QMT companion PID must be positive")
        legacy_approval_file = Path(_required("DATA_PLATFORM_QMT_LEGACY_APPROVAL_FILE"))
        expected_approval = (
            f"{SINGLE_SOURCE_APPROVAL_PREFIX} {profile_id} {sdk_release} "
            f"{python_abi} {vendor_fingerprint} {manifest_sha256} "
            f"{previous_source_unit} {previous_source_pid} "
            f"{previous_source_companion_unit} {previous_source_companion_pid}\n"
        )
        if not legacy_approval_file.is_absolute():
            raise LinuxL2SourceError("QMT source ownership approval path is invalid")
        if require_activation_files and (
            not legacy_approval_file.is_file()
            or legacy_approval_file.read_text(encoding="utf-8") != expected_approval
        ):
            raise LinuxL2SourceError("QMT source ownership approval is missing or stale")
        if not require_activation_files and legacy_approval_file.exists():
            raise LinuxL2SourceError(
                "QMT source ownership approval must be absent during staged readiness"
            )

        release_commit = _required("DATA_PLATFORM_REALTIME_RELEASE_COMMIT")
        if len(release_commit) != 40 or any(
            character not in "0123456789abcdef" for character in release_commit
        ):
            raise LinuxL2SourceError("release commit must be a full lowercase Git SHA-1")
        enable_marker = Path(_required("DATA_PLATFORM_QMT_PRODUCTION_ENABLE_MARKER"))
        expected_enable = (
            f"{ENABLE_PREFIX} {release_commit} {profile_id} {manifest_sha256}\n"
        )
        if not enable_marker.is_absolute():
            raise LinuxL2SourceError("Linux L2 production enable marker path is invalid")
        if require_activation_files and (
            not enable_marker.is_file()
            or enable_marker.read_text(encoding="utf-8") != expected_enable
        ):
            raise LinuxL2SourceError("Linux L2 production enable marker is missing or stale")
        if not require_activation_files and enable_marker.exists():
            raise LinuxL2SourceError(
                "Linux L2 production enable marker must be absent during staged readiness"
            )

        return cls(
            profile_id=profile_id,
            sdk_release=sdk_release,
            python_abi=python_abi,
            manifest_path=manifest_path,
            manifest_sha256=manifest_sha256,
            vendor_site_packages=resolved_vendor,
            vendor_runtime_sha256=vendor_fingerprint,
            native_ingress_library=native_ingress.resolve(),
            native_ingress_sha256=native_ingress_sha256,
            sdk_host=sdk_host,
            sdk_port=sdk_port,
            datacenter_unit=datacenter_unit,
            legacy_approval_file=legacy_approval_file,
            previous_source_unit=previous_source_unit,
            previous_source_pid=previous_source_pid,
            previous_source_companion_unit=previous_source_companion_unit,
            previous_source_companion_pid=previous_source_companion_pid,
            release_commit=release_commit,
            enable_marker=enable_marker,
        )

    def check_service_ready(self, *, timeout_seconds: float = 1.0) -> None:
        if self.sdk_port is None:
            raise LinuxL2SourceError("SDK port is unavailable")
        try:
            connection = socket.create_connection(
                (self.sdk_host, self.sdk_port), timeout=timeout_seconds
            )
        except OSError as error:
            raise LinuxL2SourceError("manual Linux L2 service is not reachable") from error
        connection.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    checks = parser.add_mutually_exclusive_group()
    checks.add_argument("--check", action="store_true")
    checks.add_argument("--check-staged", action="store_true")
    checks.add_argument("--check-service", action="store_true")
    args = parser.parse_args(argv)
    try:
        config = LinuxL2SourceConfig.from_environment(
            require_activation_files=not args.check_staged
        )
        if args.check_service:
            config.check_service_ready()
    except (LinuxL2SourceError, OSError) as error:
        print(f"Linux L2 source configuration failed: {error}", file=os.sys.stderr)
        return 1
    if args.check or args.check_staged or args.check_service:
        print("LINUX_L2_SOURCE_CONFIG=PASS")
        if args.check_staged:
            print("LINUX_L2_STAGED_READINESS=PASS")
            print("activation_files=absent")
        if args.check_service:
            print("LINUX_L2_SERVICE_READY=PASS")
        print("sdk_invoked=false")
        return 0

    from realtime.runtime.role_service import main as role_main

    return role_main(["--role", "qmt-source"])


if __name__ == "__main__":
    raise SystemExit(main())


__all__ = ["LinuxL2SourceConfig", "LinuxL2SourceError", "main"]
