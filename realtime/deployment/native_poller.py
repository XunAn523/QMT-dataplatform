"""Deterministic four-route process layout and narrowly scoped ingress patch."""
import re

ROUTES = (
    ("quote", "/ws/quote", 28801),
    ("l2quote", "/ws/poller/l2/quote", 28803),
    ("order", "/ws/poller/l2/order", 28805),
    ("transaction", "/ws/poller/l2/transaction", 28807),
)


def layout():
    return tuple({"unit": f"data-platform-original-{name}-{replica}.service",
                  "route": path, "port": port+replica, "replica": replica}
                 for index, (name, path, port) in enumerate(ROUTES) for replica in range(2))


def render_source_enable(previous, commit):
    match = re.fullmatch(r"ENABLE_LINUX_L2_SOURCE_V1 ([0-9a-f]{40}) ([^\s]+) ([0-9a-f]{64})\n", previous)
    if not match or not re.fullmatch(r"[0-9a-f]{40}", commit):
        raise ValueError("source activation marker must be valid and commit-bound")
    return f"ENABLE_LINUX_L2_SOURCE_V1 {commit} {match[2]} {match[3]}\n"


def render_ingress(original):
    pattern = r"    location ~ \^/ws/\(quote\|poller/l2/\(quote\|order\|transaction\)\)\$ \{[^{}]*\}"
    if len(re.findall(pattern, original)) != 1:
        raise ValueError("expected exactly one existing original-WS route block")
    upstreams, locations = [], []
    for name, path, port in ROUTES:
        upstream = "data_platform_original_"+name
        upstreams.append(f"upstream {upstream} {{\n    zone {upstream} 64k;\n    least_conn;\n"
                         f"    server 127.0.0.1:{port} max_fails=1 fail_timeout=1s;\n"
                         f"    server 127.0.0.1:{port+1} max_fails=1 fail_timeout=1s;\n    keepalive 16;\n}}\n")
        locations.append(f"    location = {path} {{\n        proxy_pass http://{upstream};\n"
                         "        proxy_http_version 1.1;\n        proxy_set_header Upgrade $http_upgrade;\n"
                         "        proxy_set_header Connection $data_platform_stable_connection_upgrade;\n"
                         "        proxy_set_header Host $host;\n        proxy_set_header X-Forwarded-For \"\";\n"
                         "        proxy_connect_timeout 1s;\n        proxy_read_timeout 30s;\n"
                         "        proxy_send_timeout 2s;\n        proxy_buffering off;\n    }")
    return "\n".join(upstreams)+"\n"+re.sub(pattern, "\n\n".join(locations), original)


def render_unit(template, commit, entry):
    if not re.fullmatch(r"[0-9a-f]{40}", commit):
        raise ValueError("full release commit required")
    template = re.sub(r"^(?:PartOf|BindsTo|Requires|Before)=.*(?:\n|$)", "", template, flags=re.M)
    return template+f'''\n[Unit]
Description=Original QMT WS {entry['route']} replica {entry['replica']}
PartOf=
BindsTo=
Requires=

[Service]
Slice=data-platform-original.slice
ExecStart=
ExecStart=/usr/bin/env PYTHONPATH=/opt/data-platform/releases/{commit} DATA_PLATFORM_REALTIME_RELEASE_COMMIT={commit} DATA_PLATFORM_LEGACY_PORT={entry['port']} DATA_PLATFORM_REALTIME_REPLICA_INDEX={entry['replica']} DATA_PLATFORM_ORIGINAL_WS_ROUTE={entry['route']} /opt/data-platform/venv-realtime-core/bin/python -m realtime.runtime.role_service --role legacy-gateway
CPUWeight=10000
CPUQuota=200%
IOWeight=10000
MemoryLow=128M
MemoryHigh=768M
MemoryMax=1G
OOMScoreAdjust=-500
TasksMax=128
Restart=on-failure
RestartSec=1
'''
