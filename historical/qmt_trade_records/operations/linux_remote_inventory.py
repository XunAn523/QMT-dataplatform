from __future__ import annotations

import argparse
import json
import os
import shlex

from ..delivery.windows_sftp_sender import config_from_environment, connect_sftp


def collect_inventory(ssh, repository_root: str) -> dict[str, object]:
    repository = shlex.quote(repository_root)
    commands = {
        "systemd_postgresql": "systemctl is-active postgresql 2>/dev/null || true",
        "tcp_5432": "ss -ltn 2>/dev/null | grep ':5432' || true",
        "docker": (
            "docker ps --format "
            + shlex.quote("{{.Names}}|{{.Image}}|{{.Ports}}")
            + " 2>/dev/null || true"
        ),
        "git_branch": "git -C " + repository + " branch --show-current 2>/dev/null || true",
        "git_head": "git -C " + repository + " rev-parse HEAD 2>/dev/null || true",
        "git_remote": "git -C " + repository + " remote get-url origin 2>/dev/null || true",
        "git_status": "git -C " + repository + " status --short 2>/dev/null | head -40",
        "quant_postgres_environment": (
            "docker inspect quant-postgres --format "
            + shlex.quote("{{json .Config.Env}}")
            + " 2>/dev/null || true"
        ),
    }
    result = {}
    for name, command in commands.items():
        _stdin, stdout, stderr = ssh.exec_command(command, timeout=20)
        output = stdout.read().decode("utf-8", "replace").strip()
        error = stderr.read().decode("utf-8", "replace").strip()
        code = stdout.channel.recv_exit_status()
        if code != 0:
            raise RuntimeError(name + " inventory command failed: " + error)
        if name == "quant_postgres_environment":
            values = json.loads(output or "[]")
            environment = dict(
                value.split("=", 1) for value in values if "=" in value
            )
            result[name] = {
                "POSTGRES_USER": environment.get("POSTGRES_USER", ""),
                "POSTGRES_DB": environment.get("POSTGRES_DB", ""),
                "POSTGRES_PASSWORD": (
                    "SET" if environment.get("POSTGRES_PASSWORD") else "NOT_SET"
                ),
                "POSTGRES_PASSWORD_FILE": (
                    "SET" if environment.get("POSTGRES_PASSWORD_FILE") else "NOT_SET"
                ),
            }
        else:
            result[name] = output
    return result


def main(argv=None, *, environ=None) -> int:
    parser = argparse.ArgumentParser(description="Read-only Linux deployment inventory")
    parser.add_argument(
        "--repository-root", default="/data/projects/test_home/data-platform"
    )
    args = parser.parse_args(argv)
    environment = os.environ if environ is None else environ
    ssh = sftp = None
    try:
        config = config_from_environment(environment)
        ssh, sftp = connect_sftp(config)
        sftp.close()
        sftp = None
        result = collect_inventory(ssh, args.repository_root)
    except Exception as exc:
        print(json.dumps({
            "status": "LINUX_INVENTORY_FAIL",
            "error_type": type(exc).__name__,
            "error": str(exc),
        }, ensure_ascii=False))
        return 1
    finally:
        if sftp is not None:
            sftp.close()
        if ssh is not None:
            ssh.close()
    print(json.dumps({"status": "LINUX_INVENTORY_PASS", **result},
                     ensure_ascii=False, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
