#Requires -RunAsAdministrator
param()
$ErrorActionPreference="Stop"
$s=Get-Service NOTPaper -ErrorAction SilentlyContinue
if($s){
 if($s.Status -ne "Stopped"){Stop-Service NOTPaper; $s.WaitForStatus("Stopped",[TimeSpan]::FromSeconds(60))}
 & sc.exe delete NOTPaper
 if($LASTEXITCODE -ne 0){throw "Failed to remove service"}
}
$root=Join-Path $env:ProgramFiles "NOTPaper"
if(Test-Path $root){Remove-Item -LiteralPath $root -Recurse -Force}
Write-Host "Service removed. PostgreSQL database and protected configuration retained."
