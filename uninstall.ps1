#Requires -RunAsAdministrator
# Default: removes the service and program files only; database, config and logs are kept.
# -RemoveData additionally drops the notpaper database and role and deletes ProgramData\NOTPaper.
# It requires typing DELETE and, unless -SkipBackup, writes a pg_dump custom-format backup first.
param(
 [switch]$RemoveData,
 [string]$Psql="",
 [string]$PgHost="127.0.0.1",
 [int]$PgPort=5432,
 [string]$PgAdmin="postgres",
 [Security.SecureString]$PgAdminPassword,
 [string]$BackupDir=(Join-Path $env:USERPROFILE "NOTPaper-backup"),
 [switch]$SkipBackup,
 [string]$ConfirmText=""
)
$ErrorActionPreference="Stop"
if($RemoveData){
 if(!$Psql -or !(Test-Path $Psql)){throw "-RemoveData needs -Psql path to psql.exe"}
 if(!$ConfirmText){$ConfirmText=Read-Host "This permanently deletes the NOTPaper database, configuration and logs. Type DELETE to continue"}
 if($ConfirmText -ne "DELETE"){throw "Cancelled; nothing removed."}
}
$s=Get-Service NOTPaper -ErrorAction SilentlyContinue
if($s){
 if($s.Status -ne "Stopped"){Stop-Service NOTPaper; $s.WaitForStatus("Stopped",[TimeSpan]::FromSeconds(60))}
 & sc.exe delete NOTPaper
 if($LASTEXITCODE -ne 0){throw "Failed to remove service"}
}
$root=Join-Path $env:ProgramFiles "NOTPaper"
if(Test-Path $root){Remove-Item -LiteralPath $root -Recurse -Force}
if(!$RemoveData){Write-Host "Service removed. PostgreSQL database and protected configuration retained."; return}
$data=Join-Path $env:ProgramData "NOTPaper"
$secret=$PgAdminPassword
if(!$secret){$secret=Read-Host "PostgreSQL admin password" -AsSecureString}
$ptr=[Runtime.InteropServices.Marshal]::SecureStringToBSTR($secret)
try{
 $env:PGPASSWORD=[Runtime.InteropServices.Marshal]::PtrToStringBSTR($ptr)
 $exists=(& $Psql -X -w -t -A -h $PgHost -p $PgPort -U $PgAdmin -d postgres -c "SELECT 1 FROM pg_database WHERE datname='notpaper'" | Out-String).Trim()
 if($LASTEXITCODE -ne 0){throw "Cannot connect to PostgreSQL"}
 if($exists -eq "1" -and !$SkipBackup){
  $dump=Join-Path (Split-Path $Psql -Parent) "pg_dump.exe"
  if(!(Test-Path $dump)){throw "pg_dump.exe not found next to psql.exe; use -SkipBackup to delete without backup"}
  New-Item -ItemType Directory -Force $BackupDir | Out-Null
  $file=Join-Path $BackupDir ("notpaper-"+(Get-Date -Format "yyyyMMdd-HHmmss")+".dump")
  & $dump -w -h $PgHost -p $PgPort -U $PgAdmin -Fc -f $file notpaper
  if($LASTEXITCODE -ne 0){throw "Backup failed; database NOT deleted"}
  Write-Host "Backup written: $file"
 }
 "DROP DATABASE IF EXISTS notpaper WITH (FORCE);" | & $Psql -X -w -v ON_ERROR_STOP=1 -h $PgHost -p $PgPort -U $PgAdmin -d postgres
 if($LASTEXITCODE -ne 0){throw "DROP DATABASE failed"}
 "DROP ROLE IF EXISTS notpaper;" | & $Psql -X -w -v ON_ERROR_STOP=1 -h $PgHost -p $PgPort -U $PgAdmin -d postgres
 if($LASTEXITCODE -ne 0){throw "DROP ROLE failed"}
}finally{
 Remove-Item Env:PGPASSWORD -ErrorAction SilentlyContinue
 [Runtime.InteropServices.Marshal]::ZeroFreeBSTR($ptr)
}
if(Test-Path $data){Remove-Item -LiteralPath $data -Recurse -Force}
Write-Host "Service, database, role, configuration and logs removed."
