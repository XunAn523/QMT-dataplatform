$TradeRecordsRepositoryRoot = "D:\projects\pro\data-platform"
$TradeRecordsVenvPath = "D:\projects\pro\data-platform\historical\qmt_trade_records\.venv-windows"
$TradeRecordsSourceRoot = "D:\projects\pro\data-platform\artifacts\historical\qmt_trade_records\runtime\source"
$TradeRecordsQueueRoot = "D:\projects\pro\data-platform\artifacts\historical\qmt_trade_records\runtime\delivery_queue"
$TradeRecordsLogRoot = "D:\projects\pro\data-platform\artifacts\historical\qmt_trade_records\runtime\logs"
$TradeRecordsAccountIds = @(
    "18886101811",
    "18885365763",
    "8885753611",
    "8890018561"
)

$env:QMT_TRADE_RECORDS_SFTP_HOST = "60.190.249.91"
$env:QMT_TRADE_RECORDS_SFTP_PORT = "22"
$env:QMT_TRADE_RECORDS_SFTP_USERNAME = "xuanling"
$env:QMT_TRADE_RECORDS_SFTP_REMOTE_ROOT = "/data/projects/test_home/deliveries/historical/qmt_trade_records"
$env:QMT_TRADE_RECORDS_SFTP_ACK_ROOT = "/data/projects/test_home/acks/historical/qmt_trade_records"
$env:QMT_TRADE_RECORDS_SFTP_KNOWN_HOSTS = "C:\Users\Administrator\.ssh\known_hosts"
$env:QMT_TRADE_RECORDS_SFTP_PASSWORD_FILE = "C:\Users\Administrator\AppData\Local\data-platform\historical\qmt_trade_records\qmt-sftp-password.dpapi"
$env:QMT_TRADE_RECORDS_SFTP_USE_AGENT = "0"
$env:QMT_TRADE_RECORDS_WECOM_WEBHOOK_FILE = "C:\Users\Administrator\AppData\Local\data-platform\historical\qmt_trade_records\qmt-wecom-webhook.dpapi"
