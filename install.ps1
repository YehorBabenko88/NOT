#Requires -RunAsAdministrator
param(
 [Parameter(Mandatory=$true)][string]$Psql,
 [string]$PgHost="127.0.0.1",
 [int]$PgPort=5432,
 [string]$PgAdmin="postgres",
 [string]$Python="python",
 [string]$TelegramChatId="",
 [string]$TelegramUserId="",
 [switch]$ReuseExisting,
 [Security.SecureString]$PgAdminPassword,
 [switch]$NoStart,
 [switch]$CollectOnly
)
$ErrorActionPreference="Stop"
if(($TelegramChatId -and !$TelegramUserId) -or ($TelegramUserId -and !$TelegramChatId)){throw "Both Telegram IDs are required or omit both."}
$root=Join-Path $env:ProgramFiles "NOTPaper"
$data=Join-Path $env:ProgramData "NOTPaper"
function Check { if ($LASTEXITCODE -ne 0) { throw "External command failed: $LASTEXITCODE" } }
if(Get-Service NOTPaper -ErrorAction SilentlyContinue){throw "NOTPaper already installed; uninstall service first (database retained)."}
if((Test-Path (Join-Path $data "config.json")) -and !$ReuseExisting){throw "Existing configuration retained; use -ReuseExisting for reinstall."}
if($ReuseExisting -and !(Test-Path (Join-Path $data "config.json"))){throw "No existing configuration to reuse."}
New-Item -ItemType Directory -Force $root,$data | Out-Null
# Restrict executable code to administrators and SYSTEM; service identity can read/execute only.
& icacls.exe $root /inheritance:r /grant:r '*S-1-5-32-544:(OI)(CI)F' '*S-1-5-18:(OI)(CI)F' '*S-1-5-19:(OI)(CI)RX'; Check
& icacls.exe $data /inheritance:r /grant:r '*S-1-5-32-544:(OI)(CI)F' '*S-1-5-18:(OI)(CI)F' '*S-1-5-19:(OI)(CI)M'; Check
foreach($f in @("not_core.py","not_service.py","telegram_ui.py","schema.sql","requirements.txt","service_host.cs","market_transport.py","orderbook.py","storage_health.py","experiment_engine.py","research_report.py","live_probe.py","report_store.py","preflight.py")){Copy-Item (Join-Path $PSScriptRoot $f) $root -Force}
# live_probe.py imports diagnostics/probe.py (read-only qualification tool).
New-Item -ItemType Directory -Force (Join-Path $root "diagnostics") | Out-Null
Copy-Item (Join-Path $PSScriptRoot "diagnostics\probe.py") (Join-Path $root "diagnostics") -Force
& $Python -m venv (Join-Path $root ".venv"); Check
& (Join-Path $root ".venv\Scripts\python.exe") -m pip install -r (Join-Path $root "requirements.txt"); Check
$csc=Join-Path $env:WINDIR "Microsoft.NET\Framework64\v4.0.30319\csc.exe"
if(!(Test-Path $csc)){throw ".NET Framework C# compiler not found"}
& $csc /nologo /target:exe "/out:$root\NOTHost.exe" /reference:System.ServiceProcess.dll "$root\service_host.cs"; Check
# Existing PostgreSQL server required. Unique application role and database; fail if already exist.
if(!$ReuseExisting){
$bytes=New-Object byte[] 32
$rng=[Security.Cryptography.RandomNumberGenerator]::Create();$rng.GetBytes($bytes);$rng.Dispose()
$pw=([BitConverter]::ToString($bytes)).Replace("-","").ToLowerInvariant()
$adminSecret=$PgAdminPassword
if(!$adminSecret){$adminSecret=Read-Host "PostgreSQL admin password" -AsSecureString}
$ptr=[Runtime.InteropServices.Marshal]::SecureStringToBSTR($adminSecret)
try{
 $env:PGPASSWORD=[Runtime.InteropServices.Marshal]::PtrToStringBSTR($ptr)
 "CREATE ROLE notpaper LOGIN PASSWORD '$pw';" | & $Psql -X -w -v ON_ERROR_STOP=1 -h $PgHost -p $PgPort -U $PgAdmin -d postgres; Check
 "CREATE DATABASE notpaper OWNER notpaper;" | & $Psql -X -w -v ON_ERROR_STOP=1 -h $PgHost -p $PgPort -U $PgAdmin -d postgres; Check
}finally{
 Remove-Item Env:PGPASSWORD -ErrorAction SilentlyContinue
 [Runtime.InteropServices.Marshal]::ZeroFreeBSTR($ptr)
}
$token=""
if($TelegramChatId -and $TelegramUserId){
 $sec=Read-Host "Telegram bot token" -AsSecureString
 $ptr=[Runtime.InteropServices.Marshal]::SecureStringToBSTR($sec)
 try{$token=[Runtime.InteropServices.Marshal]::PtrToStringBSTR($ptr)}finally{[Runtime.InteropServices.Marshal]::ZeroFreeBSTR($ptr)}
}
@{
 dsn="host=$PgHost port=$PgPort dbname=notpaper user=notpaper password=$pw connect_timeout=5"
 rest="https://api.bybit.com"; ws="wss://stream.bybit.com/v5/public/linear"
 fee="0.00055";slip="0.0002";notional="100"
 telegram_token=$token;telegram_chat_id=$TelegramChatId;telegram_user_id=$TelegramUserId
} | ConvertTo-Json | Set-Content -Encoding UTF8 (Join-Path $data "config.json")
}
# Verify dependencies, configuration and dedicated DB access before SCM registration.
$preArgs=@("--config",(Join-Path $data "config.json"),"--init-schema")
if($CollectOnly){$preArgs+="--collect-only"}
& (Join-Path $root ".venv\Scripts\python.exe") (Join-Path $root "preflight.py") @preArgs; Check
New-Service -Name NOTPaper -BinaryPathName ('"'+$root+'\NOTHost.exe"') -DisplayName 'NOTUSDT Paper Trading' -StartupType Manual | Out-Null
& sc.exe config NOTPaper start= delayed-auto obj= 'NT AUTHORITY\LocalService'; Check
& sc.exe failure NOTPaper reset= 86400 actions= restart/5000/restart/15000/restart/60000; Check
& sc.exe failureflag NOTPaper 1; Check
# Explicitly grant ordinary authenticated users query rights only, not STOP/CHANGE_CONFIG.
& sc.exe sdset NOTPaper 'D:(A;;CCDCLCSWRPWPDTLOCRSDRCWDWO;;;SY)(A;;CCDCLCSWRPWPDTLOCRSDRCWDWO;;;BA)(A;;CCLCSWLOCRRC;;;AU)'; Check
if(!$NoStart){& sc.exe start NOTPaper; Check}
Write-Host "Installed NOTPaper. No real orders; data is retained on uninstall."
