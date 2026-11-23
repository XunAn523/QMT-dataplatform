"""Exercise the actual uvicorn launcher over a loopback TCP socket."""
import os
import json
import shutil
import socket
import subprocess
import sys
import time
from pathlib import Path

import httpx

from historical.qmt_trade_records.api.service import PREFIX


def test_real_http_process(populated, tmp_path):
    with socket.socket() as reservation:
        reservation.bind(("127.0.0.1", 0))
        port = reservation.getsockname()[1]
    environment = {**os.environ, "QMT_TRADE_RECORDS_POSTGRES_DSN": populated[1],
                   "QMT_API_HOST": "127.0.0.1", "QMT_API_PORT": str(port)}
    environment.pop("QMT_API_DSN", None)
    with (tmp_path / "server.log").open("w+", encoding="utf-8") as log:
        process = subprocess.Popen([sys.executable, "-m", "historical.qmt_trade_records.api"],
                                   env=environment, stdout=log, stderr=log,
                                   creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0)
        try:
            with httpx.Client(base_url=f"http://127.0.0.1:{port}", trust_env=False, timeout=2) as client:
                for _ in range(100):
                    assert process.poll() is None, "API process exited before readiness"
                    try:
                        if client.get("/health/ready").status_code == 200:
                            break
                    except httpx.TransportError:
                        pass
                    time.sleep(0.1)
                else:
                    raise AssertionError("API did not become ready within 10 seconds")
                response = client.get(PREFIX + "/accounts/demo-a/trades", params={
                    "date_from": "2026-09-07", "date_to": "2026-09-07", "limit": 2})
                assert response.status_code == 200
                assert len(response.json()["items"]) == 2
                assert response.json()["meta"]["next_cursor"]
                assert client.post(PREFIX + "/accounts").status_code == 405
                if os.name == "nt":
                    shell = shutil.which("pwsh") or shutil.which("powershell")
                    assert shell, "PowerShell is required to verify the Windows example"
                    script = Path(__file__).resolve().parents[1] / "examples/query_windows.ps1"
                    output = subprocess.run([shell, "-NoProfile", "-File", str(script),
                                             "-BaseUrl", f"http://127.0.0.1:{port}", "-AccountId", "demo-a",
                                             "-DateFrom", "2026-09-07", "-DateTo", "2026-09-07",
                                             "-Limit", "2", "-AllPages"],
                                            capture_output=True, timeout=20, creationflags=subprocess.CREATE_NO_WINDOW)
                    assert output.returncode == 0, output.stderr.decode(errors="replace")
                    remaining = output.stdout.decode("utf-8-sig").strip()
                    pages = []
                    while remaining:
                        page, used = json.JSONDecoder().raw_decode(remaining)
                        pages.append(page)
                        remaining = remaining[used:].strip()
                    assert [len(page["items"]) for page in pages] == [2, 2, 1]
                    assert pages[-1]["meta"]["next_cursor"] is None
        finally:
            process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)
        log.seek(0)
        text = log.read()
        assert populated[1] not in text and "date_from=" not in text
