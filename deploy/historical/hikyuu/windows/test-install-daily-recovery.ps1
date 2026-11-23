param([string]$Installer=(Join-Path $PSScriptRoot 'install-market-daily-auto.ps1'))
$ErrorActionPreference='Stop'
$tokens=$null; $errors=$null
$ast=[Management.Automation.Language.Parser]::ParseFile($Installer,[ref]$tokens,[ref]$errors)
if ($errors) { throw 'Installer syntax is invalid.' }
$blocks=@($ast.FindAll({ param($node)
    $node -is [Management.Automation.Language.TryStatementAst] -and
        $node.Extent.Text.Contains("Register-ScheduledTask -TaskName 'Hikyuu Market Daily 1530'")
},$true))
if ($blocks.Count -ne 1) { throw 'Cannot identify task registration transaction.' }
$transaction=[scriptblock]::Create($blocks[0].Extent.Text)
$script:events=[System.Collections.Generic.List[string]]::new()
$script:failWatch=$false
function Register-ScheduledTask {
    param($TaskName,$Action,$Trigger,$Settings,$Principal,[switch]$Force,$Xml)
    if ($Xml) { $script:events.Add("RESTORE:$TaskName`:$Xml"); return }
    $script:events.Add("REGISTER:$TaskName")
    if ($script:failWatch -and $TaskName -eq 'Hikyuu Market Daily Recovery') { throw 'Simulated watchdog installation failure.' }
}
function Unregister-ScheduledTask {
    param($TaskName,[switch]$Confirm,$ErrorAction)
    $script:events.Add("REMOVE:$TaskName")
}
function Get-ScheduledTask {
    param($TaskName)
    return [pscustomobject]@{Actions=@('action');Triggers=@(
        [pscustomobject]@{Repetition=[pscustomobject]@{Interval='PT5M'}},
        [pscustomobject]@{Repetition=[pscustomobject]@{Interval=$null}})}
}
$taskAction=$trigger=$settings=$principal=$watchAction='fake'
$watchName='Hikyuu Market Daily Recovery'; $watchTriggers=@('daily','logon')
$priorDaily='daily-old'; $priorWatch='watch-old'
& $transaction
if (($script:events -join '|') -ne 'REGISTER:Hikyuu Market Daily 1530|REGISTER:Hikyuu Market Daily Recovery') {
    throw 'Successful task installation did not register both tasks.'
}
$script:events.Clear(); $script:failWatch=$true
try { & $transaction; throw 'Expected installation failure.' } catch {
    if ($_.Exception.Message -eq 'Expected installation failure.') { throw }
}
if (($script:events -join '|') -notmatch 'RESTORE:Hikyuu Market Daily 1530:daily-old\|RESTORE:Hikyuu Market Daily Recovery:watch-old') {
    throw 'Installation failure did not restore both original tasks.'
}
$script:events.Clear(); $priorDaily=$null; $priorWatch=$null
try { & $transaction; throw 'Expected installation failure.' } catch {
    if ($_.Exception.Message -eq 'Expected installation failure.') { throw }
}
if (($script:events -join '|') -notmatch 'REMOVE:Hikyuu Market Daily 1530\|REMOVE:Hikyuu Market Daily Recovery') {
    throw 'Failed first installation did not remove its newly created tasks.'
}
Write-Output 'WINDOWS_DAILY_RECOVERY_INSTALL_ROLLBACK_TEST_PASSED'
