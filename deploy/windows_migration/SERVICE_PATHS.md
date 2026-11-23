# Windows service path contract

The remote deployment uses these fixed paths. Configure your QMT strategies to write to the matching source/state paths.

## QMT K-line

- QMT source output: `D:\projects\pro\data-platform\artifacts\historical\qmt_kline\runtime\source`
- QMT state/heartbeat: `D:\projects\pro\data-platform\artifacts\historical\qmt_kline\runtime\state`
- Windows delivery state: `D:\projects\pro\data-platform\artifacts\historical\qmt_kline\runtime\delivery`
- Dedicated Python: `D:\projects\pro\data-platform\historical\qmt_kline\.venv\Scripts\python.exe`
- Environment file: `%LOCALAPPDATA%\data-platform\historical\qmt_kline\environment.ps1`
- Scheduled task: `QMT DAILY Pipeline` (one-minute trigger)
- Linux incoming: `/data/projects/test_home/deliveries/historical/qmt_kline`
- Linux ACK: `/data/projects/test_home/acks/historical/qmt_kline`

## QMT trade records

- QMT source output: `D:\projects\pro\data-platform\artifacts\historical\qmt_trade_records\runtime\source\account_id=<account_id>`
- QMT state: `D:\projects\pro\data-platform\artifacts\historical\qmt_trade_records\runtime\state`
- Windows queue: `D:\projects\pro\data-platform\artifacts\historical\qmt_trade_records\runtime\delivery_queue`
- Windows logs: `D:\projects\pro\data-platform\artifacts\historical\qmt_trade_records\runtime\logs`
- Dedicated Python: `D:\projects\pro\data-platform\historical\qmt_trade_records\.venv-windows\Scripts\python.exe`
- Environment file: `%LOCALAPPDATA%\data-platform\historical\qmt_trade_records\environment.ps1`
- Scheduled task: `QMT Trade Records Daily Pipeline` (15:30 start, one-minute internal polling through 18:00)
- Accounts: `18886101811`, `18885365763`, `8885753611`, `8890018561`
- Linux incoming: `/data/projects/test_home/deliveries/historical/qmt_trade_records`
- Linux ACK: `/data/projects/test_home/acks/historical/qmt_trade_records`

## Shared connection material

- SFTP host/port/user: `60.190.249.91:22`, `xuanling`
- SSH host keys: `%USERPROFILE%\.ssh\known_hosts`
- SFTP password DPAPI files and WeCom DPAPI files are created separately beneath each pipeline's `%LOCALAPPDATA%` directory.
- The password and webhook URL are entered interactively on the remote host and never stored as plaintext.
