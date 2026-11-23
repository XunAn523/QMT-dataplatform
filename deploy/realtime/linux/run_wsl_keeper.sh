#!/usr/bin/env bash
set -euo pipefail

# A Windows-side wsl.exe client must remain attached; Linux systemd services
# alone don't prevent the WSL utility VM from reaching its idle shutdown.
trap 'exit 0' TERM INT HUP
while true; do
  sleep 300 &
  wait $!
done
