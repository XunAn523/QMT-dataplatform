param([string]$Runner=(Join-Path $PSScriptRoot 'run-market-daily-auto.ps1'))
$ErrorActionPreference='Stop'
$tokens=$null; $errors=$null
$ast=[Management.Automation.Language.Parser]::ParseFile($Runner,[ref]$tokens,[ref]$errors)
if ($errors) { throw 'Runner syntax is invalid.' }
$functions=@($ast.FindAll({param($node) $node -is [Management.Automation.Language.FunctionDefinitionAst] -and $node.Name -eq 'Invoke-DailyNative'},$true))
if ($functions.Count -ne 1) { throw 'Cannot identify daily native invocation.' }
. ([scriptblock]::Create($functions[0].Extent.Text))
$root=Join-Path $env:TEMP ('hikyuu-native-test-'+[guid]::NewGuid().ToString('N'))
[IO.Directory]::CreateDirectory($root) | Out-Null
try {
    $log=Join-Path $root 'success.log'
    $code=Invoke-DailyNative $env:ComSpec @('/c','echo transient-ssh-error 1>&2 & echo PRODUCER_CONTINUED & exit /b 0') $log
    if ($code -ne 0 -or (Get-Content -LiteralPath $log -Raw) -notmatch 'PRODUCER_CONTINUED') { throw 'Native stderr interrupted the producer.' }
    $code=Invoke-DailyNative $env:ComSpec @('/c','echo transient-ssh-error 1>&2 & exit /b 7') (Join-Path $root 'failure.log')
    if ($code -ne 7) { throw 'Native failure exit was not preserved.' }
    try {
        Invoke-DailyNative (Join-Path $root 'missing.exe') @() (Join-Path $root 'missing.log') | Out-Null
        throw 'Expected missing executable failure.'
    } catch {
        if ($_.Exception.Message -eq 'Expected missing executable failure.') { throw }
    }
    Write-Output 'WINDOWS_DAILY_NATIVE_STDERR_TEST_PASSED'
} finally {
    foreach ($name in @('success.log','failure.log','missing.log')) {
        Remove-Item -LiteralPath (Join-Path $root $name) -Force -ErrorAction SilentlyContinue
    }
    Remove-Item -LiteralPath $root -Force -ErrorAction SilentlyContinue
}
