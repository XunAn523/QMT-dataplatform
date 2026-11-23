param([string]$TaskName = 'QMT DAILY Pipeline')
$ErrorActionPreference = 'Stop'
$packageRoot = Join-Path $env:USERPROFILE 'Desktop\qmt-backfill-acceptance'
$reportPath = 'D:\projects\pro\data-platform\artifacts\historical\qmt_kline\evidence\backfill_probe\probe_ddfbb07ce66644b78407135c47f6a7d8\report.json'
$task = Get-ScheduledTask -TaskName $TaskName
$actions = @($task.Actions)
if ($actions.Count -ne 1 -or [IO.Path]::GetFileName($actions[0].Execute) -ine 'wscript.exe') {
    throw 'Unexpected DAILY task action. No upload started.'
}
$quoted = [regex]::Matches($actions[0].Arguments, '"([^"]+)"')
if ($quoted.Count -ne 3 -or [IO.Path]::GetFileName($quoted[0].Groups[1].Value) -ine 'run_qmt_daily_pipeline_hidden.vbs' -or
    [IO.Path]::GetFileName($quoted[1].Groups[1].Value) -ine 'run_qmt_daily_pipeline.ps1') {
    throw 'Cannot identify DAILY environment file safely. No upload started.'
}
$environmentPath = (Resolve-Path -LiteralPath $quoted[2].Groups[1].Value).Path
$secretHelper = Join-Path (Split-Path -Parent $quoted[1].Groups[1].Value) 'password_secret.ps1'
. $environmentPath
. $secretHelper
$pythonExe = $env:QMT_WINDOWS_DELIVERY_PYTHON
if (-not (Test-Path -LiteralPath $pythonExe -PathType Leaf)) { throw 'DAILY external Python not found.' }
if ([string]::IsNullOrWhiteSpace($env:QMT_SFTP_REMOTE_ROOT)) { throw 'DAILY SFTP root missing.' }
$archive = Join-Path $env:USERPROFILE 'Desktop\qmt-backfill-linux-preflight.zip'
if (-not (Test-Path -LiteralPath $archive -PathType Leaf)) { throw 'Linux preflight archive missing from Desktop.' }
$code = @"
import os, sys, hashlib, json, posixpath
from pathlib import Path
from historical.qmt_kline.delivery.windows_daily_sftp_cli import config_from_environment, connect_sftp
config = config_from_environment(os.environ)
archive = Path(sys.argv[1])
content = archive.read_bytes()
digest = hashlib.sha256(content).hexdigest()
root = config.remote_root.rstrip('/') + '_backfill_code'
ssh, sftp = connect_sftp(config)
try:
    try:
        sftp.stat(root)
    except FileNotFoundError:
        sftp.mkdir(root)
    final = posixpath.join(root, archive.name)
    try:
        with sftp.open(final, 'rb') as stream:
            existing = hashlib.sha256(stream.read()).hexdigest()
    except FileNotFoundError:
        existing = None
    if existing and existing != digest:
        raise ValueError('Remote code archive differs; refusing overwrite')
    if not existing:
        partial = final + '.partial'
        sftp.put(str(archive), partial)
        with sftp.open(partial, 'rb') as stream:
            if hashlib.sha256(stream.read()).hexdigest() != digest:
                raise ValueError('Uploaded archive hash mismatch')
        sftp.rename(partial, final)
    print(json.dumps({'status':'CODE_UPLOADED','remote_file':final,'sha256':digest}))
finally:
    sftp.close()
    ssh.close()
"@
Push-Location -LiteralPath $packageRoot
try {
    Set-QmtSftpPasswordFromDpapiFile | Out-Null
    & $pythonExe -c $code $archive
    if ($LASTEXITCODE -ne 0) { throw 'Code upload failed.' }
} finally {
    Remove-Item Env:\QMT_SFTP_PASSWORD -ErrorAction SilentlyContinue
    Pop-Location
}
