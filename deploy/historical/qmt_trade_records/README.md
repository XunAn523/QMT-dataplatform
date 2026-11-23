# QMT trade-record deployment

This deployment is isolated from `qmt_kline`. It has separate virtual
environments, environment variables, scheduled tasks, systemd units, runtime
directories, SFTP roots, ACKs, and PostgreSQL tables.

## Windows

1. Copy `windows/environment.example.ps1` to a machine-local environment file.
2. Fill the SFTP host, host-key file, authentication, and dedicated remote roots.
   For password authentication, create the separate current-user DPAPI file
   with `windows/create_password_secret.ps1`; never reuse the K-line secret.
3. Build the dedicated environment with `windows/bootstrap_venv.ps1`.
4. Create only the dedicated runtime directories with
   `windows/initialize_runtime.ps1`.
5. Create the two reviewed remote leaf directories with
   `windows/initialize_remote.ps1` and the exact confirmation string.
6. Run the read-only `windows/run_preflight.ps1` and require
   `WINDOWS_PREFLIGHT_PASS`.
7. Run `windows/run_daily_pipeline.ps1` manually for a non-production check.
8. Install the scheduled task with `windows/install_task.ps1`. It is disabled
   unless `-Enable` is explicitly supplied.

The Windows pipeline starts at 15:30 on weekdays. Collection absence is marked
at 15:35, while transfer/import/ACK polling may continue until 16:05.

## Linux

1. Create dedicated incoming and ACK directories for the SFTP account.
2. Copy `linux/qmt-trade-records.env.example` to a root-owned mode-600 file.
3. Build the Linux environment with `linux/bootstrap-venv.sh`.
4. Apply `historical/qmt_trade_records/migrations/postgresql/20260904_trade_records.sql`.
5. Run `linux/run_preflight.sh` and require `LINUX_PREFLIGHT_PASS`.
6. Install the systemd service and timer with `linux/install-systemd.sh`.

The installer leaves both units disabled. Enable them only after a manual
end-to-end acceptance run.
