#!/usr/bin/env bash
set -euo pipefail

required=(
  QMT_LINUX_PYTHON
  QMT_LINUX_REPO_ROOT
  QMT_DAILY_LINUX_INCOMING_ROOT
  QMT_DAILY_LINUX_QUEUE_FILE
  QMT_DAILY_LINUX_ACK_ROOT
  CLICKHOUSE_URL
  CLICKHOUSE_DATABASE
  CLICKHOUSE_USER
  QMT_DAILY_CLICKHOUSE_LOCK_PATH
  QMT_DAILY_AUTOMATION_CONFIRM
)
for name in "${required[@]}"; do
  if [[ -z "${!name:-}" ]]; then
    echo "Missing required environment variable: ${name}" >&2
    exit 2
  fi
done
if [[ -z "${CREDENTIALS_DIRECTORY:-}" || ! -r "${CREDENTIALS_DIRECTORY}/clickhouse_password" ]]; then
  echo "ClickHouse systemd credential is missing" >&2
  exit 2
fi

export CLICKHOUSE_PASSWORD
CLICKHOUSE_PASSWORD="$(<"${CREDENTIALS_DIRECTORY}/clickhouse_password")"
if [[ -r "${CREDENTIALS_DIRECTORY}/wecom_webhook" ]]; then
  export QMT_WECOM_WEBHOOK_URL
  QMT_WECOM_WEBHOOK_URL="$(<"${CREDENTIALS_DIRECTORY}/wecom_webhook")"
fi
cd "${QMT_LINUX_REPO_ROOT}"
"${QMT_LINUX_PYTHON}" -m \
  historical.qmt_kline.importer.linux_daily_pipeline_cli \
  --incoming-root "${QMT_DAILY_LINUX_INCOMING_ROOT}" \
  --queue-file "${QMT_DAILY_LINUX_QUEUE_FILE}" \
  --ack-root "${QMT_DAILY_LINUX_ACK_ROOT}"

if [[ "${QMT_DAILY_RETENTION_CONFIRM:-NOT_APPROVED}" == "AUTOMATED_RETENTION_APPROVED" ]]; then
  exec "${QMT_LINUX_PYTHON}" -m \
    historical.qmt_kline.operations.daily_retention_cli \
    --platform linux \
    --queue-file "${QMT_DAILY_LINUX_QUEUE_FILE}" \
    --delivery-root "${QMT_DAILY_LINUX_INCOMING_ROOT}" \
    --ack-root "${QMT_DAILY_LINUX_ACK_ROOT}" \
    --apply
fi
