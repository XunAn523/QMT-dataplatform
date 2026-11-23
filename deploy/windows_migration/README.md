# QMT historical Windows services package

This package installs only the two Windows service pipelines and their paths/configuration. It does not install, copy, log in, or configure QMT clients.

## Primary route: Git checkout

Clone the `dev` branch to the fixed path, configure the repository-specific SSH key, and run:

```powershell
Set-ExecutionPolicy -Scope Process Bypass
& 'D:\projects\pro\data-platform\deploy\windows_migration\INSTALL_FROM_GIT.ps1'
```

Future fixes are applied with a fast-forward-only update. The update disables and stops both tasks, updates both venv installations, validates both SFTP routes, and only then restores tasks that were enabled before the update:

```powershell
& 'D:\projects\pro\data-platform\deploy\windows_migration\UPDATE_FROM_GIT.ps1' `
  -Confirmation UPDATE_REMOTE_WINDOWS_SERVICES
```

## Emergency fallback: offline package

Copy the single ZIP to the remote Windows host, extract it, then run every command in an elevated Windows PowerShell window under the final long-running user.

Fresh disabled installation:

```powershell
Set-ExecutionPolicy -Scope Process Bypass
& '.\INSTALL.ps1'
```

The installer automatically finds Python 3.12. Only use `& '.\INSTALL.ps1' -BasePython 'C:\Path\To\Python312\python.exe'` if automatic detection fails. It prompts once for the SFTP password and once for the shared WeCom webhook URL; do not paste either secret into chat or a configuration file.

If that command stops after creating some files, inspect the error and then explicitly resume. Resume accepts only the same clean Git commit and disabled tasks:

```powershell
& '.\INSTALL.ps1' -Resume
```

Disabled-state verification and optional isolated acceptance:

```powershell
& 'D:\projects\pro\data-platform\deploy\windows_migration\VERIFY.ps1' `
  -RunSyntheticLinuxE2E -SendWecomTest
```

The exact directories that QMT must write into are listed in `SERVICE_PATHS.md`. Do not enable the remote tasks until you have deployed QMT, verified those output paths, and disabled the two source-Windows tasks. The full Chinese runbook is in `docs\historical\20260905_Windows远程主机迁移方案.md` inside the cloned repository.

Prepare the two QMT strategy release files from the current Git checkout:

```powershell
& 'D:\projects\pro\data-platform\deploy\windows_migration\PREPARE_QMT_STRATEGIES.ps1'
```

Load the generated kline strategy in one QMT client. Load the generated trade-records strategy in each of the four account-specific QMT clients. The command only creates release copies under the separate `artifacts\historical\qmt_kline\release` and `artifacts\historical\qmt_trade_records\release` directories; it does not configure or start QMT.

After the source-Windows tasks are disabled, enable the remote services with the explicit safety phrase:

```powershell
& 'D:\projects\pro\data-platform\deploy\windows_migration\GO_LIVE.ps1' `
  -Confirmation REMOTE_WINDOWS_CUTOVER_APPROVED
```
