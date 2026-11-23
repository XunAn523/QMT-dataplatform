from datetime import datetime
import pytest
import os,subprocess
from scripts.verify.launch_split_acceptance_on_date import phase,windows_powershell_environment,windows_launcher_script


@pytest.mark.parametrize('at,expected',[
    ('2026-11-21T11:00:00+08:00','WAITING_FOR_DATED_LAUNCH'),
    ('2026-11-23T08:54:59+08:00','WAITING_FOR_DATED_LAUNCH'),
    ('2026-11-23T08:55:00+08:00','LAUNCH_ONCE'),
    ('2026-11-23T09:14:30+08:00','LAUNCH_ONCE'),
    ('2026-11-23T15:41:00+08:00','MISSED_WINDOW'),
    ('2026-11-24T08:55:00+08:00','MISSED_WINDOW'),
    ('2026-11-23T00:55:00+00:00','LAUNCH_ONCE'),
])
def test_only_one_dated_launch_window(at,expected):
    assert phase(datetime.fromisoformat(at),'2026-11-23')==expected


def test_naive_time_rejected():
    with pytest.raises(ValueError):phase(datetime(2026,11,23),'2026-11-23')


def test_embedded_host_module_path_is_preserved_and_system_modules_added_once():
    original={'SystemRoot':r'C:\Windows','PSModulePath':r'C:\embedded\modules','OTHER':'unchanged'}
    result=windows_powershell_environment(original)
    assert result['PSModulePath']==r'C:\Windows\System32\WindowsPowerShell\v1.0\Modules;C:\embedded\modules'
    assert windows_powershell_environment(result)==result
    assert original['PSModulePath']==r'C:\embedded\modules'
    assert result['OTHER']=='unchanged'


def test_module_path_missing_and_mixed_case():
    assert windows_powershell_environment({'WINDIR':r'D:\Windows'})['PSModulePath']==r'D:\Windows\System32\WindowsPowerShell\v1.0\Modules'
    assert 'PSModulePath' not in windows_powershell_environment({'SystemRoot':r'C:\Windows','psmodulepath':'custom'})
    with pytest.raises(ValueError):windows_powershell_environment({})


@pytest.mark.skipif(os.name!='nt',reason='requires actual Windows PowerShell module discovery')
def test_polluted_module_path_reproduces_and_fixed_child_can_hash_and_query_cim(tmp_path):
    target=tmp_path/'evidence.txt';target.write_text('immutable test evidence',encoding='utf8')
    environment=dict(os.environ);environment['PSModulePath']=str(tmp_path/'missing-modules')
    launcher=tmp_path/"launch one's test.ps1"
    launcher.write_text(
        "$ErrorActionPreference='Stop';(Get-FileHash -Algorithm SHA256 -LiteralPath '"+str(target)+"').Hash;"
        "(Get-CimInstance Win32_Process -Filter ('ProcessId='+$PID)).ProcessId",encoding='utf8')
    polluted=("Remove-Module Microsoft.PowerShell.Utility,CimCmdlets -ErrorAction SilentlyContinue;"
        "$PSModuleAutoLoadingPreference='None';$env:PSModulePath='"+str(tmp_path/'missing-modules')+"';")
    command=['powershell.exe','-NoProfile','-ExecutionPolicy','Bypass','-Command']
    broken=subprocess.run(command+[polluted+"& '"+str(launcher).replace("'","''")+"'"],env=environment,capture_output=True,timeout=20)
    assert broken.returncode!=0 and b'Get-FileHash' in broken.stderr
    fixed=subprocess.run(command+[polluted+windows_launcher_script(launcher)],env=windows_powershell_environment(environment),capture_output=True,timeout=20)
    assert fixed.returncode==0,fixed.stderr.decode('mbcs','replace')
    import hashlib
    assert hashlib.sha256(target.read_bytes()).hexdigest().upper().encode() in fixed.stdout
