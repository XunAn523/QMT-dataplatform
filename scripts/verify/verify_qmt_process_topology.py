"""Fail-closed static audit of the isolated QMT realtime deployment graph."""

from __future__ import annotations

import re
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
UNIT_ROOT = ROOT / "deployment" / "systemd"
ROLES = {
    "qmt-source": "dp-realtime-qmt",
    "raw-worker": "dp-realtime-raw",
    "archive-worker": "dp-realtime-archive",
    "l2-worker": "dp-realtime-l2",
    "bar-worker": "dp-realtime-bar",
    "checkpoint-worker": "dp-realtime-checkpoint",
    "ws-gateway": "dp-realtime-gateway",
    "metrics-worker": "dp-realtime-metrics",
}
HARDENING = {
    "NoNewPrivileges=true",
    "PrivateTmp=true",
    "ProtectSystem=strict",
    "ProtectHome=true",
    "ProtectKernelTunables=true",
    "ProtectKernelModules=true",
    "ProtectControlGroups=true",
    "RestrictNamespaces=true",
    "LockPersonality=true",
    "MemoryDenyWriteExecute=true",
    "SystemCallArchitectures=native",
}


def verify() -> None:
    errors: list[str] = []
    texts: dict[str, str] = {}
    for role, user in ROLES.items():
        path = UNIT_ROOT / f"data-platform-realtime-{role}.service"
        if not path.is_file():
            errors.append(f"missing unit: {path.name}")
            continue
        text = path.read_text(encoding="utf-8")
        texts[role] = text
        required = HARDENING | {
            "Type=notify",
            f"User={user}",
            "Group=dp-realtime",
            "Environment=PYTHONNOUSERSITE=1",
            "Restart=on-failure",
            (
                "Slice=data-platform-realtime-cold.slice"
                if role in {"archive-worker", "checkpoint-worker"}
                else "Slice=data-platform-realtime.slice"
            ),
        }
        if role != "qmt-source":
            required.add(f"--role {role}")
        for item in required:
            if item not in text:
                errors.append(f"{path.name}: missing {item}")
        if role == "archive-worker":
            # PyArrow and cold-filesystem calls can hold the GIL while bounded
            # archive work is still healthy.  The production monitor owns the
            # archive-progress and WAL-boundary checks, so an in-process
            # systemd watchdog would create a false-positive restart loop.
            if "WatchdogSec=0" not in text:
                errors.append(
                    f"{path.name}: archive watchdog exemption is not explicit"
                )
        elif not re.search(r"^WatchdogSec=[1-9]", text, re.MULTILINE):
            errors.append(f"{path.name}: watchdog is not enabled")
        for directive in ("CPUQuota", "MemoryMax", "TasksMax", "LimitNOFILE"):
            if not re.search(rf"^{directive}=", text, re.MULTILINE):
                errors.append(f"{path.name}: missing hard resource limit {directive}")
    monitor_source = (
        ROOT / "scripts" / "verify" / "monitor_realtime_production.py"
    ).read_text(encoding="utf-8")
    for item in (
        '"data-platform-realtime-archive-worker.service"',
        '"cold_archive_caught_up"',
        '"wal_sequence_boundary_safe"',
        '"wal_reclamation_progressing"',
    ):
        if item not in monitor_source:
            errors.append(
                f"archive external watchdog contract is missing monitor check {item}"
            )
    qmt = texts.get("qmt-source", "")
    if (
        "/venv-realtime-qmt/" not in qmt
        or "qmt.env" not in qmt
        or "LoadCredential=qmt-token:" not in qmt
        or "LoadCredential=control-plane-dsn:" not in qmt
    ):
        errors.append("qmt-source: isolated venv/env/credential gate is incomplete")
    if "ConditionPathExists=/etc/data-platform/realtime/qmt-production-enabled" not in qmt:
        errors.append("qmt-source: Step 8 production enable gate is missing")
    if "Environment=DATA_PLATFORM_REALTIME_SOURCE_RUNTIME=linux" not in qmt:
        errors.append("qmt-source: Linux production runtime identity is missing")
    for item in (
        "Wants=data-platform-realtime-raw-worker.service data-platform-realtime-qmt-datacenter.service",
        "BindsTo=data-platform-realtime-qmt-datacenter.service",
        "After=network-online.target data-platform-realtime-raw-worker.service data-platform-realtime-qmt-datacenter.service",
    ):
        if item not in qmt:
            errors.append(f"qmt-source: managed datacenter ordering is missing {item}")
    for item in (
        "realtime.runtime.linux_l2_source --check",
        "realtime.runtime.linux_l2_source --check-service",
        "realtime.runtime.linux_l2_source",
        "/etc/data-platform/realtime/legacy-platform.json",
        "/var/lib/data-platform/realtime/deployment/legacy-platform-baseline.json",
        "ExecStartPre=+/usr/local/libexec/data-platform-realtime-production-legacy-guard",
    ):
        if item not in qmt:
            errors.append(f"qmt-source: Linux source preflight is missing {item}")
    guard_wrapper = (
        ROOT / "deploy" / "realtime" / "linux" / "verify_production_legacy_guard.sh"
    ).read_text(encoding="utf-8")
    for item in (
        "data-platform-realtime-legacy-guard.py",
        "/var/lib/data-platform/realtime/qmt/legacy-platform-prestart.json",
        "DATA_PLATFORM_QMT_PREVIOUS_SOURCE_UNIT",
        "DATA_PLATFORM_QMT_PREVIOUS_SOURCE_COMPANION_UNIT",
        "m1-l2-fitted.service",
    ):
        if item not in guard_wrapper:
            errors.append(f"QMT production guard wrapper is missing {item}")
    for item in (
        "StartLimitIntervalSec=15min",
        "StartLimitBurst=3",
        "RestartSteps=6",
        "RestartMaxDelaySec=60s",
    ):
        if item not in qmt:
            errors.append(f"qmt-source: bounded long-run retry is missing {item}")
    for role, text in texts.items():
        if role == "qmt-source":
            continue
        credential_allowed = (
            role == "ws-gateway"
            and "LoadCredential=resume-hmac-secret:" in text
        )
        if (
            "/venv-realtime-core/" not in text
            or "qmt.env" in text
            or "LoadCredential=" in text and not credential_allowed
        ):
            errors.append(f"{role}: core-only environment isolation failed")
        if "AF_INET" in text and role not in {
            "raw-worker",
            "l2-worker",
            "bar-worker",
            "ws-gateway",
            "metrics-worker",
        }:
            errors.append(f"{role}: network address family is over-permissive")
    checkpoint = texts.get("checkpoint-worker", "")
    for path in (
        "/var/lib/data-platform/realtime/l2",
        "/var/lib/data-platform/realtime/bars",
        "/var/lib/data-platform/realtime/checkpoint-offset",
    ):
        if path not in checkpoint:
            errors.append(f"checkpoint-worker lacks write access to {path}")
    role_source = (ROOT / "realtime" / "runtime" / "role_service.py").read_text(
        encoding="utf-8"
    )
    if "checkpoint_writes_enabled=False" not in role_source:
        errors.append(
            "hot worker checkpoint isolation is missing "
            "checkpoint_writes_enabled=False"
        )
    for root in ("l2_root", "bar_root"):
        guard = rf"config\.{root},\s*writable=False"
        if not re.search(guard, role_source):
            errors.append(
                f"hot worker checkpoint isolation is missing config.{root}, "
                "writable=False"
            )
    if role_source.count("max_json_payload_bytes=CHECKPOINT_MAX_JSON_PAYLOAD_BYTES") < 2:
        errors.append("checkpoint cold transport payload bound is not applied at both ends")
    for guard in (
        "controller.acquire",
        "controller.start_session",
        "publication_gate=controller",
        "controller.renew",
        "controller.fence_publication()",
        "renewal_failure",
    ):
        if guard not in role_source:
            errors.append(f"QMT source ownership gate is missing {guard}")
    if "Wants=data-platform-realtime-raw-worker.service" not in qmt:
        errors.append("qmt-source must start after raw-worker")
    for role, text in texts.items():
        if re.search(r"^Requires=data-platform-realtime-", text, re.MULTILINE):
            errors.append(f"{role}: hard realtime service dependency can cascade failure")
    raw = texts.get("raw-worker", "")
    for downstream in ("l2-worker", "bar-worker", "ws-gateway"):
        if f"data-platform-realtime-{downstream}.service" not in raw:
            errors.append(f"raw-worker lacks downstream readiness edge to {downstream}")
    if "Before=data-platform-realtime-qmt-source.service" not in raw:
        errors.append("raw-worker must be ready before qmt-source")
    if not (UNIT_ROOT / "data-platform-realtime.target").is_file():
        errors.append("realtime target is missing")
    if not (UNIT_ROOT / "data-platform-realtime.slice").is_file():
        errors.append("realtime resource slice is missing")
    test_source = UNIT_ROOT / "data-platform-realtime-ws-test-source.service.example"
    test_source_text = test_source.read_text(encoding="utf-8") if test_source.is_file() else ""
    for item in (
        "Conflicts=data-platform-realtime-qmt-source.service",
        "ConditionPathExists=!/etc/data-platform/realtime/qmt-production-enabled",
        "/venv-realtime-core/",
        "ws-test-source-token",
    ):
        if item not in test_source_text:
            errors.append(f"WS replacement source isolation is missing {item}")
    if "data-platform-realtime-ws-test-source" in (UNIT_ROOT / "data-platform-realtime.target").read_text(encoding="utf-8"):
        errors.append("WS replacement source must never be enabled by the production target")
    datacenter = UNIT_ROOT / "data-platform-realtime-qmt-datacenter.service"
    datacenter_text = datacenter.read_text(encoding="utf-8") if datacenter.is_file() else ""
    for item in (
        "Type=simple",
        "User=dp-realtime-qmt",
        "LoadCredential=qmt-token:",
        "realtime.runtime.linux_l2_datacenter --check",
        "realtime.runtime.linux_l2_datacenter",
        "Before=data-platform-realtime-qmt-source.service",
        "Restart=no",
        "OnFailure=data-platform-realtime-qmt-recovery.service",
        "OnFailureJobMode=replace",
        "MemoryDenyWriteExecute=false",
        "WorkingDirectory=/run/data-platform/realtime/qmt-datacenter",
        "ExecStartPre=/usr/bin/mkdir -p /run/data-platform/realtime/qmt-datacenter/data/log",
        "TasksMax=2048",
        "TimeoutStartSec=120s",
    ):
        if item not in datacenter_text:
            errors.append(f"QMT datacenter unit is missing {item}")
    recovery = UNIT_ROOT / "data-platform-realtime-qmt-recovery.service"
    recovery_text = recovery.read_text(encoding="utf-8") if recovery.is_file() else ""
    for item in (
        "Type=oneshot",
        "data-platform-realtime-qmt-recovery",
        "ConditionPathExists=/etc/data-platform/realtime/qmt-production-enabled",
        # The bounded recovery path can spend 180 seconds draining vendor TCP
        # state, 120 seconds starting the datacenter, and another 60 seconds
        # proving SDK readiness.  Keep headroom for system scheduling and cold
        # starts instead of killing a healthy single-owner handoff at 300s.
        "TimeoutStartSec=1200s",
    ):
        if item not in recovery_text:
            errors.append(f"QMT recovery unit is missing {item}")
    target_text = (UNIT_ROOT / "data-platform-realtime.target").read_text(
        encoding="utf-8"
    )
    if "Wants=data-platform-realtime-qmt-recovery.service" not in target_text:
        errors.append("realtime target must enter QMT through guarded recovery")
    guarded_after = (
        "After=network-online.target systemd-tmpfiles-setup.service "
        "data-platform-realtime-qmt-recovery.service"
    )
    if guarded_after not in target_text:
        errors.append("realtime target does not wait for guarded QMT recovery")
    if "data-platform-realtime-qmt-datacenter" in target_text:
        errors.append("QMT datacenter must start only inside the guarded handoff")
    if "data-platform-realtime-qmt-source.service" in target_text:
        errors.append("QMT source must start only inside the guarded handoff")
    slice_text = (UNIT_ROOT / "data-platform-realtime.slice").read_text(encoding="utf-8")
    if "TasksMax=4096" not in slice_text:
        errors.append("realtime slice task budget cannot contain the measured QMT datacenter")
    linux_runner = ROOT / "scripts" / "verify" / "run_qmt_stage7_linux_multiprocess.py"
    linux_runner_text = linux_runner.read_text(encoding="utf-8") if linux_runner.is_file() else ""
    for item in (
        "systemctl",
        "data-platform-realtime-l2-worker.service",
        "data-platform-realtime-checkpoint-worker.service",
        "data-platform-realtime-ws-gateway.service",
        "internal_fit_p99_ns",
        "sdk_invoked",
        "--expected-commit",
    ):
        if item not in linux_runner_text:
            errors.append(f"Linux multi-process acceptance runner is missing {item}")
    stage7_units = {
        "data-platform-realtime-stage7-24h.service": (
            "ConditionPathExists=!/etc/data-platform/realtime/qmt-production-enabled",
            "Conflicts=data-platform-realtime-qmt-source.service",
            "/usr/local/libexec/data-platform-realtime-stage7-24h",
        ),
        "data-platform-realtime-stage7-gray.service": (
            "ConditionPathExists=!/etc/data-platform/realtime/qmt-production-enabled",
            "Conflicts=data-platform-realtime-qmt-source.service",
            "/usr/local/libexec/data-platform-realtime-stage7-gray-day",
        ),
        "data-platform-realtime-stage7-gray.timer": (
            "09:20:00 Asia/Shanghai",
            "Persistent=false",
            "data-platform-realtime-stage7-gray.service",
        ),
    }
    for name, required in stage7_units.items():
        path = UNIT_ROOT / name
        text = path.read_text(encoding="utf-8") if path.is_file() else ""
        for item in required:
            if item not in text:
                errors.append(f"{name}: missing Stage 7 orchestration guard {item}")
    for name in ("run_stage7_24h.sh", "run_stage7_gray_day.sh"):
        launcher = ROOT / "deploy" / "realtime" / "linux" / name
        launcher_text = launcher.read_text(encoding="utf-8") if launcher.is_file() else ""
        for item in (
            "qmt-production-enabled",
            "stage7-acceptance.lock",
            "--expected-commit",
        ):
            if item not in launcher_text:
                errors.append(f"{name}: missing Stage 7 frozen-run guard {item}")
    owner_source = (ROOT / "realtime" / "control_plane" / "owner.py").read_text(
        encoding="utf-8"
    )
    for item in (
        "_lease_monotonic_deadline_ns",
        "request_started_ns + self.lease_duration_ns",
        "monotonic_ns() >= self._lease_monotonic_deadline_ns",
    ):
        if item not in owner_source:
            errors.append(f"cross-runtime owner publication fence is missing {item}")
    owner_probe = ROOT / "scripts" / "verify" / "verify_qmt_owner_guard.py"
    owner_probe_text = (
        owner_probe.read_text(encoding="utf-8") if owner_probe.is_file() else ""
    )
    for item in (
        "--expect-free",
        "--expect-owner",
        "--expect-active",
        "probe_owner_guard",
    ):
        if item not in owner_probe_text:
            errors.append(f"QMT owner guard preflight is missing {item}")
    production_scripts = {
        "start_linux_l2_candidate.sh": (
            "verify_legacy_platform_guard",
            "legacy-guard-candidate-ready",
            "SDK_STARTED=FALSE",
            "OLD_SERVICES_STOPPED=FALSE",
            "candidate unit is already active",
            ".data-platform-release-commit",
        ),
        "activate_linux_l2_production.sh": (
            "verify_linux_l2_activation",
            "--multiprocess-report",
            "APPROVE_LINUX_L2_PRODUCTION_V1",
            "ENABLE_LINUX_L2_SOURCE_V1",
            "--expect-free",
            "--expect-active",
            "verify_linux_l2_live_readiness",
            "trap activation_failed ERR",
            "APPROVE_LINUX_L2_SINGLE_SOURCE_DUAL_OUTPUT_V2",
            "PREVIOUS_SOURCE_QUIESCED=TRUE",
            'systemctl start "${datacenter_unit}"',
            'systemctl stop "${datacenter_unit}"',
            "seq 1 120",
            "linux-l2-activation.v3",
            'systemctl disable "${previous_source_unit}"',
            'systemctl enable "${previous_source_unit}"',
            "DATA_PLATFORM_REALTIME_MODE=production",
            "DATA_PLATFORM_REALTIME_COMPAT_OUTPUT_MODE=production",
            "DATA_PLATFORM_REALTIME_ACCESS_MODE=trusted-intranet",
            '"/proc/${candidate_pid}/environ"',
            '--allow-inactive-unit "${previous_source_unit}"',
            ".data-platform-release-commit",
            "require_root_dp_file",
            "DATA_PLATFORM_QMT_PYTHON_ABI",
        ),
        "rollback_linux_l2_production.sh": (
            "refusing ambiguous Linux L2 rollback",
            "systemctl stop data-platform-realtime-qmt-source.service",
            'systemctl start "${previous_source_unit}"',
            "PREVIOUS_SOURCE_RESTORED=TRUE",
            "NEW_WAL_DELETED=FALSE",
            'systemctl stop "${datacenter_unit}"',
            "linux-l2-activation.v3",
            'systemctl enable "${previous_source_unit}"',
        ),
    }
    for name, required in production_scripts.items():
        path = ROOT / "deploy" / "realtime" / "linux" / name
        text = path.read_text(encoding="utf-8") if path.is_file() else ""
        for item in required:
            if item not in text:
                errors.append(f"Linux production script {name} is missing {item}")
        if "systemctl reload nginx" in text or "nginx -s reload" in text:
            errors.append(f"Linux production script {name} must not reload Nginx")
    control_plane_release = (
        ROOT / "scripts" / "release" / "prepare_linux_l2_control_plane.py"
    )
    control_plane_text = (
        control_plane_release.read_text(encoding="utf-8")
        if control_plane_release.is_file()
        else ""
    )
    for item in (
        "APPROVE_LINUX_L2_CONTROL_PLANE_V1",
        'assume_role="owner_data_platform"',
        "WsVisibility.INTERNAL",
        "SourceStatus.ENABLED",
        "runtime role cannot read",
        "realtime_subscription_manifest",
        "systemd-credential:qmt-token",
    ):
        if item not in control_plane_text:
            errors.append(f"Linux control-plane release gate is missing {item}")
    replica = UNIT_ROOT / "data-platform-realtime-ws-gateway-replica.service"
    replica_text = replica.read_text(encoding="utf-8") if replica.is_file() else ""
    for item in (
        "--role ws-gateway",
        "DATA_PLATFORM_REALTIME_WS_PORT=28766",
        "Restart=on-failure",
        "LoadCredential=resume-hmac-secret:",
    ):
        if item not in replica_text:
            errors.append(f"gateway replica is missing {item}")
    for role in ("l2", "bar"):
        fit_replica = UNIT_ROOT / f"data-platform-realtime-{role}-worker-replica.service"
        fit_text = fit_replica.read_text(encoding="utf-8") if fit_replica.is_file() else ""
        for item in (
            f"--role {role}-worker",
            "DATA_PLATFORM_REALTIME_REPLICA_INDEX=1",
            "Restart=on-failure",
        ):
            if item not in fit_text:
                errors.append(f"{role} replica is missing {item}")
    nginx = ROOT / "deployment" / "nginx" / "data-platform-stable-26001.conf"
    nginx_text = nginx.read_text(encoding="utf-8") if nginx.is_file() else ""
    for item in (
        "upstream data_platform_stable_realtime_gateways",
        "include /etc/data-platform/realtime/nginx/upstreams/active.conf;",
        "proxy_pass http://data_platform_stable_realtime_gateways",
        "listen 192.168.251.1:26001 ssl;",
        "listen 127.0.0.1:26001;",
    ):
        if item not in nginx_text:
            errors.append(f"nginx gateway HA configuration is missing {item}")
    upstream_root = ROOT / "deployment" / "nginx" / "realtime-upstreams"
    for color, ports in {"blue": (28765, 28766), "green": (28775, 28776)}.items():
        path = upstream_root / f"{color}.conf"
        text = path.read_text(encoding="utf-8") if path.is_file() else ""
        for port in ports:
            if f"server 127.0.0.1:{port}" not in text:
                errors.append(f"nginx {color} upstream is missing loopback port {port}")
    green_units = {
        "data-platform-realtime-l2-worker-green.service": "dp-realtime-l2",
        "data-platform-realtime-l2-worker-green-replica.service": "dp-realtime-l2",
        "data-platform-realtime-bar-worker-green.service": "dp-realtime-bar",
        "data-platform-realtime-bar-worker-green-replica.service": "dp-realtime-bar",
        "data-platform-realtime-ws-gateway-green.service": "dp-realtime-gateway",
        "data-platform-realtime-ws-gateway-green-replica.service": "dp-realtime-gateway",
    }
    for name, user in green_units.items():
        path = UNIT_ROOT / name
        text = path.read_text(encoding="utf-8") if path.is_file() else ""
        for item in HARDENING | {
            "/opt/data-platform/venv-realtime-green/bin/python",
            "EnvironmentFile=/etc/data-platform/realtime/green.env",
            f"User={user}",
            "Restart=on-failure",
        }:
            if item not in text:
                errors.append(f"green gateway unit {name} is missing {item}")
        if "ws-gateway" in name and "LoadCredential=resume-hmac-secret:" not in text:
            errors.append(f"green gateway unit {name} lacks its resume credential")
    for name, required in {
        "switch_realtime_upstream.sh": (
            "verify_qmt_blue_green_candidate.py",
            "qmt-blue-green-approved",
            "mv -Tf",
            "OLD_SERVICES_STOPPED=FALSE",
        ),
        "rollback_realtime_upstream.sh": (
            "refusing ambiguous rollback",
            "mv -Tf",
            "SERVICES_STOPPED=FALSE",
        ),
    }.items():
        path = ROOT / "deploy" / "realtime" / "linux" / name
        text = path.read_text(encoding="utf-8") if path.is_file() else ""
        for item in required:
            if item not in text:
                errors.append(f"blue/green script {name} is missing {item}")
        if "systemctl stop" in text:
            errors.append(f"blue/green script {name} must not stop retained services")
    candidate = (
        ROOT
        / "deploy"
        / "realtime"
        / "blue-green"
        / "candidate.green.example.json"
    )
    candidate_text = candidate.read_text(encoding="utf-8") if candidate.is_file() else ""
    for item in (
        '"l2-worker", "green-s0-r0"',
        '"bar-worker", "green-s0-r0"',
        '"ws-gateway", "green-r0"',
        "data-platform-realtime-l2-worker-green.service",
        "data-platform-realtime-bar-worker-green.service",
        "data-platform-realtime-ws-gateway-green.service",
    ):
        if item not in candidate_text:
            errors.append(f"green full-hot-path manifest is missing {item}")
    tmpfiles = ROOT / "deployment" / "tmpfiles.d" / "data-platform-realtime.conf"
    if not tmpfiles.is_file() or "/var/lib/data-platform/realtime/ipc 0770 root dp-realtime" not in tmpfiles.read_text(encoding="utf-8"):
        errors.append("shared IPC tmpfiles ownership is missing")
    core_env = ROOT / "deploy" / "realtime" / "env" / "core.env.example"
    core_text = core_env.read_text(encoding="utf-8") if core_env.is_file() else ""
    required_live = {
        "DATA_PLATFORM_REALTIME_DATA_TRANSPORT=live",
        "DATA_PLATFORM_REALTIME_LIVE_RAW_ENDPOINT=ipc://",
        "DATA_PLATFORM_REALTIME_LIVE_CHECKPOINT_ENDPOINT=ipc://",
        "DATA_PLATFORM_REALTIME_LIVE_L2_ENDPOINT=ipc://",
        "DATA_PLATFORM_REALTIME_LIVE_BAR_ENDPOINT=ipc://",
        "DATA_PLATFORM_REALTIME_LIVE_METRICS_ENDPOINT=ipc://",
        "DATA_PLATFORM_REALTIME_LIVE_HIGH_WATERMARK=",
        "DATA_PLATFORM_REALTIME_CHECKPOINT_OFFSET_ROOT=",
        "DATA_PLATFORM_REALTIME_METRICS_PORT=",
        "DATA_PLATFORM_REALTIME_COMPAT_OUTPUT_MODE=shadow",
    }
    for item in required_live:
        if item not in core_text:
            errors.append(f"core.env.example: missing live transport setting {item}")
    qmt_env = ROOT / "deploy" / "realtime" / "env" / "qmt.env.example"
    qmt_text = qmt_env.read_text(encoding="utf-8") if qmt_env.is_file() else ""
    for forbidden in ("C:\\", "WINDOWS_BIND", "WINDOWS_ENABLE", "WSL"):
        if forbidden in qmt_text:
            errors.append(f"Linux qmt.env.example contains Windows boundary {forbidden}")
    for required in (
        "DATA_PLATFORM_QMT_BINDING_MODULE=",
        "DATA_PLATFORM_QMT_PROVIDER_API=",
        "DATA_PLATFORM_QMT_VENDOR_SITE_PACKAGES=",
        "DATA_PLATFORM_QMT_VENDOR_RUNTIME_SHA256=",
        "DATA_PLATFORM_QMT_PYTHON_ABI=",
        "DATA_PLATFORM_QMT_LEGACY_SOURCE_MODE=blocked",
    ):
        if required not in qmt_text:
            errors.append(f"Linux qmt.env.example is missing {required}")
    linux_source = ROOT / "realtime" / "runtime" / "linux_l2_source.py"
    linux_source_text = (
        linux_source.read_text(encoding="utf-8") if linux_source.is_file() else ""
    )
    for item in (
        "xtquant.xtdata.v1",
        "APPROVE_LINUX_L2_SINGLE_SOURCE_DUAL_OUTPUT_V2",
        "single-source-dual-output",
        "sdk_invoked=false",
        "check_service_ready",
        'from realtime.runtime.role_service import main as role_main',
    ):
        if item not in linux_source_text:
            errors.append(f"Linux L2 source boundary is missing {item}")
    compat_unit = UNIT_ROOT / "data-platform-realtime-compat-writer.service"
    compat_unit_text = compat_unit.read_text(encoding="utf-8") if compat_unit.is_file() else ""
    if "SupplementaryGroups=xuanling" not in compat_unit_text:
        errors.append("compatibility writer cannot access the retained latest socket group")
    for item in (
        "DATA_PLATFORM_REALTIME_COMPAT_OUTPUT_MODE",
        "replay compatibility writer must use shadow output mode",
        "production compatibility writer requires explicit production output mode",
    ):
        if item not in role_source:
            errors.append(f"compatibility writer output fence is missing {item}")
    if "target=watchdog" not in role_source or "_watchdog(next_watchdog)" not in role_source:
        errors.append("live roles lack their independent systemd watchdog heartbeat")
    for item in (
        "_filesystem_metrics(config.wal_root",
        'f"{prefix}_disk_free_bytes"',
        'f"{prefix}_disk_free_inodes"',
        "os.statvfs",
    ):
        if item not in role_source:
            errors.append(f"raw WAL storage telemetry is missing {item}")
    if errors:
        raise SystemExit("QMT process topology verification failed:\n- " + "\n- ".join(errors))
    print("QMT process topology verification PASS")


if __name__ == "__main__":
    verify()
