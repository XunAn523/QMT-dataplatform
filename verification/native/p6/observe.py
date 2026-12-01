"""Stream live resource and application samples for the P6 soak runbook."""

import argparse
import ctypes
import json
import math
import os
import shutil
import time
from ctypes import wintypes
from pathlib import Path
from urllib.parse import urlsplit

import httpx

MIN_SOAK_SECONDS = 72 * 60 * 60


class Memory(ctypes.Structure):
    _fields_ = [("size", wintypes.DWORD), ("faults", wintypes.DWORD)] + [
        (key, ctypes.c_size_t) for key in (
            "peak_working_set", "working_set", "peak_paged_pool", "paged_pool",
            "peak_nonpaged_pool", "nonpaged_pool", "pagefile", "peak_pagefile", "private_bytes"
        )
    ]


def sample_process(pid):
    if os.name != "nt":
        raise ValueError("process sampling currently supports Windows")
    if type(pid) is not int or not 1 <= pid <= 2**32-1:
        raise ValueError("invalid process ID")
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.OpenProcess.argtypes = (wintypes.DWORD, wintypes.BOOL, wintypes.DWORD)
    kernel.OpenProcess.restype = wintypes.HANDLE
    kernel.CloseHandle.argtypes = (wintypes.HANDLE,)
    kernel.GetProcessTimes.argtypes = (wintypes.HANDLE,) + (ctypes.POINTER(wintypes.FILETIME),)*4
    kernel.K32GetProcessMemoryInfo.argtypes = (wintypes.HANDLE, ctypes.POINTER(Memory), wintypes.DWORD)
    handle = kernel.OpenProcess(0x1000 | 0x10, False, pid)
    if not handle:
        raise ctypes.WinError(ctypes.get_last_error())
    try:
        memory = Memory()
        memory.size = ctypes.sizeof(memory)
        creation, end, user, system = (wintypes.FILETIME() for _ in range(4))
        if not kernel.K32GetProcessMemoryInfo(handle, ctypes.byref(memory), memory.size):
            raise ctypes.WinError(ctypes.get_last_error())
        if not kernel.GetProcessTimes(handle, ctypes.byref(creation), ctypes.byref(end),
                                      ctypes.byref(system), ctypes.byref(user)):
            raise ctypes.WinError(ctypes.get_last_error())
    finally:
        kernel.CloseHandle(handle)

    def ticks(value):
        return (value.dwHighDateTime << 32) + value.dwLowDateTime

    return dict(pid=pid, start_filetime=ticks(creation), cpu_seconds=(ticks(system)+ticks(user))/1e7,
                rss_bytes=memory.working_set, private_bytes=memory.private_bytes)


def sample_status(value):
    l1 = value["l1"]
    return dict(failure=value["failure"], source_ready=value["source_ready"],
                archive_error=value["archive_error"], l2_queue=value["l2_queue"],
                archive=value["archive"], timings=value["timings"], counters=value["counters"],
                l1={key: l1.get(key) for key in ("day", "cleaned", "pending_minutes", "persistence_healthy",
                                                "unadmitted_total", "accepted_serial", "processed_serial")})


def collect(url, token, pids, path, disk, *, seconds, interval):
    parsed = urlsplit(url)
    if (parsed.scheme != "http" or parsed.hostname != "127.0.0.1" or not parsed.port
            or parsed.username or parsed.password or parsed.query or parsed.fragment
            or parsed.path not in ("", "/")):
        raise ValueError("collector uses only the local standalone listener")
    if (not math.isfinite(seconds) or not math.isfinite(interval) or not 1 <= interval <= seconds <= 168*3600
            or not token or not 1 <= len(pids) <= 64 or len(set(pids)) != len(pids)):
        raise ValueError("invalid collector bounds or missing bearer")
    starts, samples, failures, restart = {}, 0, 0, False
    begin = time.monotonic()
    with path.open("x", encoding="utf-8") as report, httpx.Client(timeout=4, trust_env=False) as client:
        scheduled = begin
        while scheduled <= begin + seconds:
            time.sleep(max(0, scheduled - time.monotonic()))
            now = time.monotonic()
            if now >= begin + seconds and samples:
                break
            row = dict(wall_time_ns=time.time_ns(), elapsed_seconds=now-begin,
                       late_seconds=max(0, now-scheduled), disk_free_bytes=shutil.disk_usage(disk).free)
            try:
                response = client.get(url.rstrip("/") + "/api/v1/realtime/status",
                                      headers={"Authorization": "Bearer " + token})
                response.raise_for_status()
                row["status"] = sample_status(response.json())
                row["processes"] = [sample_process(pid) for pid in pids]
                for process in row["processes"]:
                    key = process["pid"]
                    stamp = process["start_filetime"]
                    restart |= starts.setdefault(key, stamp) != stamp
                if row["status"]["failure"] or row["status"]["archive_error"] or not row["status"]["source_ready"]:
                    failures += 1
            except (httpx.HTTPError, OSError, ValueError, KeyError) as exc:
                failures += 1
                row["error_type"] = type(exc).__name__
            report.write(json.dumps(row, separators=(",", ":"), allow_nan=False) + "\n")
            report.flush()
            samples += 1
            scheduled += interval
            while scheduled < time.monotonic():
                failures += 1
                scheduled += interval
    time.sleep(max(0, begin + seconds - time.monotonic()))
    elapsed = time.monotonic()-begin
    return dict(samples=samples, measured_seconds=elapsed, missed_or_unhealthy=failures, process_replaced=restart,
                t08_duration="PASS" if elapsed >= MIN_SOAK_SECONDS and not failures and not restart else "UNVERIFIED",
                production="UNVERIFIED", requires_data_and_cleanup_review=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", required=True)
    parser.add_argument("--pid", type=int, action="append", required=True)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--disk", type=Path, default=Path.cwd())
    parser.add_argument("--seconds", type=float, default=MIN_SOAK_SECONDS)
    parser.add_argument("--interval", type=float, default=30)
    args = parser.parse_args()
    result = collect(args.url, os.getenv("QMT_STANDALONE_BEARER"), args.pid, args.output, args.disk,
                     seconds=args.seconds, interval=args.interval)
    with args.output.with_suffix(".summary.json").open("x", encoding="utf-8") as report:
        json.dump(result, report, indent=2)
        report.write("\n")
    print(json.dumps(result))


if __name__ == "__main__":
    main()
