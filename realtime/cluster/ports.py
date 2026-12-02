"""Configuration for the P7 shared object port used by P8 workers."""

import subprocess

from .archive import Rgw, SharedArchive


def archive_port(store, config):
    command = config["durability_probe"]
    if (not isinstance(command, list) or not command or not all(isinstance(arg, str) for arg in command)):
        raise ValueError("object durability probe must be an explicit executable and arguments")

    def healthy():
        try:
            return subprocess.run(command, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                  stderr=subprocess.DEVNULL, timeout=10, check=False).returncode == 0
        except (OSError, subprocess.TimeoutExpired):
            return False

    return SharedArchive(store, Rgw(config["endpoint"], config["bucket"], config["policy"], healthy))
