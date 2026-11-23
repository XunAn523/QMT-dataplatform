#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 1 || $# -gt 3 ]]; then
  echo "usage: set-automation-state.sh enable-canary|enable-production|disable [ENV_FILE] [CONFIRMATION]" >&2
  exit 2
fi
[[ ${EUID} -eq 0 ]] || { echo "must run as root" >&2; exit 2; }

action="$1"
env_file="${2:-/etc/data-platform/historical/qmt_kline/qmt-daily-pipeline.env}"
confirmation="${3:-}"

case "$action" in
  enable-canary|enable-production)
    if [[ "$action" == "enable-production" ]]; then
      required_confirmation="PRODUCTION_AUTOMATION_APPROVED"
      enabled_state="PRODUCTION_AUTOMATION_ENABLED"
    else
      required_confirmation="CANARY_AUTOMATION_APPROVED"
      enabled_state="CANARY_AUTOMATION_ENABLED"
    fi
    [[ "$confirmation" == "$required_confirmation" ]] || {
      echo "enable requires the exact confirmation for the selected level" >&2
      exit 2
    }
    grep -q '^QMT_DAILY_AUTOMATION_CONFIRM=AUTOMATED_DAILY_IMPORT_APPROVED$' \
      "$env_file" || {
      echo "environment remains fail-closed" >&2
      exit 2
    }
    systemctl enable --now qmt-daily-pipeline.timer
    ;;
  disable)
    systemctl disable --now qmt-daily-pipeline.timer
    ;;
  *)
    echo "action must be enable-canary, enable-production, or disable" >&2
    exit 2
    ;;
esac

echo "TIMER_ENABLED=$(systemctl is-enabled qmt-daily-pipeline.timer 2>&1 || true)"
echo "TIMER_ACTIVE=$(systemctl is-active qmt-daily-pipeline.timer 2>&1 || true)"
echo "SERVICE_ACTIVE=$(systemctl is-active qmt-daily-pipeline.service 2>&1 || true)"
if [[ "$action" == "disable" ]]; then
  echo "AUTOMATION_STATE=INSTALLED_DISABLED"
else
  echo "AUTOMATION_STATE=${enabled_state}"
fi
