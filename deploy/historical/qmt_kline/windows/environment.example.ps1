# Non-secret values. Review every path before installing the scheduled task.
$env:QMT_WINDOWS_DELIVERY_PYTHON = "D:\projects\pro\data-platform\historical\qmt_kline\.venv\Scripts\python.exe"
$env:QMT_DAILY_SOURCE_ROOT = "D:\projects\pro\data-platform\artifacts\historical\qmt_kline\runtime\source"
$env:QMT_DAILY_DELIVERY_ROOT = "D:\projects\pro\data-platform\artifacts\historical\qmt_kline\runtime\delivery"
$env:QMT_DAILY_WINDOWS_QUEUE_FILE = "D:\projects\pro\data-platform\artifacts\historical\qmt_kline\runtime\delivery\state\queue.json"
$env:QMT_DAILY_WINDOWS_ACK_ROOT = "D:\projects\pro\data-platform\artifacts\historical\qmt_kline\runtime\delivery\acks"
$env:QMT_DAILY_WINDOWS_LOG_ROOT = "D:\projects\pro\data-platform\artifacts\historical\qmt_kline\runtime\delivery\logs"
$env:QMT_DAILY_STATUS_FILE = "D:\projects\pro\data-platform\artifacts\historical\qmt_kline\runtime\delivery\state\current_status.json"
$env:QMT_DAILY_QMT_HEARTBEAT_FILE = "D:\projects\pro\data-platform\artifacts\historical\qmt_kline\runtime\state\heartbeat.json"
$env:QMT_DAILY_QMT_LEDGER_FILE = "D:\projects\pro\data-platform\artifacts\historical\qmt_kline\runtime\state\ledger.json"
$env:QMT_DAILY_RETENTION_CONFIRM = "NOT_APPROVED"
$env:QMT_SFTP_HOST = "60.190.249.91"
$env:QMT_SFTP_PORT = "22"
$env:QMT_SFTP_USERNAME = "xuanling"
$env:QMT_SFTP_REMOTE_ROOT = "/data/projects/test_home/deliveries/historical/qmt_kline"
$env:QMT_SFTP_REMOTE_ACK_ROOT = "/data/projects/test_home/acks/historical/qmt_kline"
$env:QMT_SFTP_KNOWN_HOSTS = "C:\Users\Administrator\.ssh\known_hosts"
$env:QMT_SFTP_USE_AGENT = "0"
$env:QMT_SFTP_PASSWORD_FILE = "C:\Users\Administrator\AppData\Local\data-platform\historical\qmt_kline\qmt-sftp-password.dpapi"
$env:QMT_WECOM_WEBHOOK_FILE = "C:\Users\Administrator\AppData\Local\data-platform\historical\qmt_kline\qmt-wecom-webhook.dpapi"

# Do not add QMT_SFTP_PASSWORD or private-key passphrases to this file.
# create_password_secret.ps1 writes a current-user DPAPI ciphertext file.
# Copy this template outside Git, restrict it to the scheduled-task user, and
# pass that copy to install_task.ps1 as -EnvironmentFile.
# Load an encrypted key into ssh-agent before enabling the task.
