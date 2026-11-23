"""Read-only validation of the explicitly installed original WS process layout."""
import json
import re
import subprocess
import urllib.request
from pathlib import Path

MARKER = Path("/etc/data-platform/realtime/original-ws-isolation.json")


def check(*, allow_historical_restarts=False):
    from scripts.verify.probe_original_poller_ws import _probe, ROUTES
    from realtime.deployment.native_poller import layout
    value = json.loads(MARKER.read_text())
    commit = value.get("gateway_commit", value["commit"])
    assert re.fullmatch(r"[0-9a-f]{40}", commit)
    entries = layout()
    units = {}
    assert value["gateways"] == list(entries)
    for entry in entries:
        result = subprocess.run(["systemctl", "show", entry["unit"], "-p", "ActiveState", "-p", "MainPID",
                                 "-p", "NRestarts", "-p", "CPUWeight", "-p", "MemoryMax"], check=True, capture_output=True, text=True)
        state = dict(line.split("=", 1) for line in result.stdout.splitlines() if "=" in line)
        assert state["ActiveState"] == "active"
        if not allow_historical_restarts:
            assert state["NRestarts"] == "0"
        units[entry['unit']] = state
        assert state["CPUWeight"] == "10000" and int(state["MemoryMax"]) > 0
        pid = int(state["MainPID"])
        environment = Path(f"/proc/{pid}/environ").read_bytes().split(b"\0")
        assert f"DATA_PLATFORM_REALTIME_RELEASE_COMMIT={commit}".encode() in environment
        assert f"DATA_PLATFORM_ORIGINAL_WS_ROUTE={entry['route']}".encode() in environment
        with urllib.request.urlopen(f"http://127.0.0.1:{entry['port']}/healthz", timeout=3) as response:
            health = json.load(response)
        assert health["status"] == "ready" and health["release_commit"] == commit
        assert health["native_projection_failure_total"] == 0
        _probe("127.0.0.1", entry["port"], "688008.SH", entry["route"], dict(ROUTES)[entry["route"]], strict=True)
    return {"passed": True, "commit": commit, "independent_gateways": len(entries), "units": units}


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument('--allow-historical-restarts', action='store_true')
    args = parser.parse_args()
    print(json.dumps(check(allow_historical_restarts=args.allow_historical_restarts)))
