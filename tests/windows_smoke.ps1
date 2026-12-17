# Disposable GitHub-hosted Windows runner only; not a user workstation.
#Requires -RunAsAdministrator
$ErrorActionPreference="Stop"
$root=Join-Path $env:ProgramFiles "NOTPaper"
$data=Join-Path $env:ProgramData "NOTPaper"
$repo=Split-Path $PSScriptRoot -Parent
$pg=Get-Service -Name 'postgresql*' | Select-Object -First 1
if(!$pg){throw "Runner PostgreSQL not found"}
Set-Service $pg.Name -StartupType Manual
Start-Service $pg.Name
$psql=Join-Path $env:PGBIN "psql.exe"
$admin=ConvertTo-SecureString 'root' -AsPlainText -Force # documented disposable runner password
function Wait-Until([scriptblock]$Test,[int]$Seconds=90){
 $deadline=(Get-Date).AddSeconds($Seconds)
 do{if(& $Test){return};Start-Sleep -Seconds 2}while((Get-Date) -lt $deadline)
 throw "Timed out waiting for service condition"
}
function Get-NotProcess { Get-CimInstance Win32_Service -Filter "Name='NOTPaper'" }
try{
 & (Join-Path $repo 'install.ps1') -Psql $psql -PgAdminPassword $admin -Python (Get-Command python.exe).Source -NoStart -CollectOnly
 $configPath=Join-Path $data "config.json"
 $cfg=Get-Content $configPath -Raw | ConvertFrom-Json
 # Intentionally unreachable localhost endpoint, no real Bybit/Telegram dependency.
 $cfg.rest="http://127.0.0.1:1"
 $cfg.ws="ws://127.0.0.1:1"
 $cfg | ConvertTo-Json | Set-Content -Encoding UTF8 $configPath
 $sddl=(& sc.exe sdshow NOTPaper | Out-String)
 if($sddl -notmatch '\(A;;CCLCSWLOCRRC;;;AU\)'){throw "Unexpected ordinary-user service ACL"}
 $svc=Get-NotProcess
 if($svc.StartName -notmatch 'LocalService'){throw "Unexpected service identity"}
 Start-Service NOTPaper
 Wait-Until { (Get-Service NOTPaper).Status -eq "Running" -and (Test-Path (Join-Path $data "heartbeat")) }
 $env:PGPASSWORD='root'
 Wait-Until {
  $v=& $psql -X -w -t -A -U postgres -h 127.0.0.1 -d notpaper -c "SELECT to_regclass('public.trades') IS NOT NULL"
  ($LASTEXITCODE -eq 0) -and (($v | Out-String).Trim() -eq 't')
 }
 $v=& $psql -X -w -t -A -U postgres -h 127.0.0.1 -d notpaper -c "SELECT value FROM settings WHERE key='paused'"
 if(($v | Out-String).Trim() -ne 'true'){throw "CollectOnly preflight did not persist pause"}
 Remove-Item Env:PGPASSWORD -ErrorAction SilentlyContinue
 if(!(Test-Path (Join-Path $data "service.log"))){throw "Service log missing"}
 $old=(Get-NotProcess).ProcessId
 if(!$old){throw "Service PID missing"}
 $oldChildren=@(Get-CimInstance Win32_Process | Where-Object ParentProcessId -eq $old | Select-Object -ExpandProperty ProcessId)
 Stop-Process -Id $old -Force
 Wait-Until { $n=Get-NotProcess; $n.State -eq 'Running' -and $n.ProcessId -ne 0 -and $n.ProcessId -ne $old } 120
 foreach($id0 in $oldChildren){if(Get-Process -Id $id0 -ErrorAction SilentlyContinue){throw "Orphan child process"}}
 Stop-Service NOTPaper
 Wait-Until {(Get-Service NOTPaper).Status -eq "Stopped"}
 Start-Service NOTPaper
 Wait-Until {(Get-Service NOTPaper).Status -eq "Running"}
 & (Join-Path $repo 'uninstall.ps1')
 Wait-Until {!(Get-Service NOTPaper -ErrorAction SilentlyContinue)}
 if(!(Test-Path $configPath)){throw "Configuration unexpectedly removed"}
 & (Join-Path $repo 'install.ps1') -Psql $psql -Python (Get-Command python.exe).Source -ReuseExisting -NoStart
 Start-Service NOTPaper
 Wait-Until {(Get-Service NOTPaper).Status -eq "Running"}
 if(!(Test-Path (Join-Path $root "diagnostics\probe.py"))){throw "diagnostics not installed"}
 # Full removal: backup, database, role, configuration.
 $backup=Join-Path $env:RUNNER_TEMP "notpaper-backup"
 & (Join-Path $repo 'uninstall.ps1') -RemoveData -Psql $psql -PgAdminPassword $admin -ConfirmText DELETE -BackupDir $backup
 if(Get-Service NOTPaper -ErrorAction SilentlyContinue){throw "Service still present"}
 if(Test-Path $data){throw "ProgramData not removed"}
 if(!(Get-ChildItem $backup -Filter *.dump)){throw "Backup missing"}
 $env:PGPASSWORD='root'
 $v=& $psql -X -w -t -A -U postgres -h 127.0.0.1 -d postgres -c "SELECT count(*) FROM pg_database WHERE datname='notpaper'"
 if(($v | Out-String).Trim() -ne '0'){throw "Database not dropped"}
 Remove-Item Env:PGPASSWORD -ErrorAction SilentlyContinue
 Write-Host "WINDOWS_SCM_SMOKE_PASS"
}finally{
 Remove-Item Env:PGPASSWORD -ErrorAction SilentlyContinue
 & (Join-Path $repo 'uninstall.ps1')
}
