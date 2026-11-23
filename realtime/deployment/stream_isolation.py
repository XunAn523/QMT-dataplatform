"""One bounded process pair per public realtime stream; no source mutation."""
import re

ROUTES = (("raw", "/ws/raw", 28811), ("book", "/ws/l2-book", 28813),
          ("bars", "/ws/bars", 28815))


def layout():
    return tuple(dict(name=name, route=route, port=port+i, replica=i,
                      unit=f"data-platform-stream-{name}-{i}.service")
                 for name, route, port in ROUTES for i in range(2))


def render_ingress(original):
    pattern = r"    location ~ \^/ws/\(raw\|l2-book\|bars\)\$ \{[^{}]*\}"
    if len(re.findall(pattern, original)) != 1:
        raise ValueError("expected exactly one combined realtime route")
    upstreams, locations = [], []
    for name, route, port in ROUTES:
        upstream = f"data_platform_stream_{name}"
        upstreams.append(f"upstream {upstream} {{\n    zone {upstream} 64k;\n    least_conn;\n"
                         f"    server 127.0.0.1:{port} max_fails=1 fail_timeout=1s;\n"
                         f"    server 127.0.0.1:{port+1} max_fails=1 fail_timeout=1s;\n    keepalive 16;\n}}\n")
        locations.append(f"    location = {route} {{\n        proxy_pass http://{upstream};\n"
                         "        proxy_http_version 1.1;\n        proxy_set_header Upgrade $http_upgrade;\n"
                         "        proxy_set_header Connection $data_platform_stable_connection_upgrade;\n"
                         "        proxy_set_header X-Forwarded-For \"\";\n        proxy_connect_timeout 1s;\n"
                         "        proxy_read_timeout 30s;\n        proxy_send_timeout 2s;\n"
                         "        proxy_buffering off;\n    }")
    return "\n".join(upstreams)+"\n"+re.sub(pattern, "\n\n".join(locations), original)


def render_unit(template, commit, entry):
    if not re.fullmatch(r"[0-9a-f]{40}", commit) or entry not in layout():
        raise ValueError("validated release and topology required")
    name, index = entry['name'], entry['replica']
    template = strip_dependency_links(template)
    # Bars legitimately fan out one transaction into five period snapshots.
    # Keep the auction burst bounded, but larger than the generic mailbox.
    capacity = (
        " DATA_PLATFORM_REALTIME_WS_SUBSCRIPTION_CAPACITY=4096"
        if name == "bars"
        else ""
    )
    return template+f'''
[Unit]
Description=Isolated realtime {name} WS replica {index}
PartOf=
BindsTo=
Requires=
Before=
StartLimitIntervalSec=0

[Service]
Slice=data-platform-stream-{name}.slice
ExecStart=
ExecStart=/usr/bin/env PYTHONPATH=/opt/data-platform/releases/{commit} DATA_PLATFORM_REALTIME_RELEASE_COMMIT={commit} DATA_PLATFORM_REALTIME_WS_PORT={entry['port']} DATA_PLATFORM_REALTIME_REPLICA_INDEX={index} DATA_PLATFORM_REALTIME_WS_ROUTE={entry['route']} DATA_PLATFORM_REALTIME_GATEWAY_AUDIT_ROOT=/var/lib/data-platform/realtime/stream-{name}-{index}{capacity} /opt/data-platform/venv-realtime-core/bin/python -m realtime.runtime.role_service --role ws-gateway
RuntimeDirectory=
RuntimeDirectory=data-platform/realtime/stream-{name}-{index}
StateDirectory=
StateDirectory=data-platform/realtime/stream-{name}-{index}
CPUWeight=500
CPUQuota=200%
IOWeight=500
MemoryLow=128M
MemoryHigh=1536M
MemoryMax=2G
TasksMax=128
Restart=on-failure
RestartSec=1
'''


def render_slice(name):
    if name not in {r[0] for r in ROUTES}:
        raise ValueError("unsupported stream")
    return f"[Unit]\nDescription=Isolated {name} stream budget\n[Slice]\nCPUWeight=500\nCPUQuota=400%\nMemoryHigh=3G\nMemoryMax=4G\nIOWeight=500\n"


def strip_dependency_links(unit):
    # systemd dependencies cannot be reset with an empty assignment. Remove
    # inherited declarations in the complete generated standalone unit instead.
    return re.sub(r"^(?:PartOf|BindsTo|Requires|Before)=.*(?:\n|$)", "", unit, flags=re.M)
