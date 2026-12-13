<#
.SYNOPSIS
    Configures the local Windows Mosquitto 2.x service for LAN communication.
.DESCRIPTION
    Run from an ELEVATED (Administrator) PowerShell prompt:
      .\setup_mosquitto_lan.ps1 -Username iot_pi
#>
param(
    [string]$Username = "",
    [switch]$AllowAnonymousForTest
)

$ErrorActionPreference = "Stop"

$isAdmin = ([Security.Principal.WindowsPrincipal][Security.Principal.WindowsIdentity]::GetCurrent()).IsInRole(
    [Security.Principal.WindowsBuiltInRole]::Administrator
)
if (-not $isAdmin) {
    throw "Please run this script from an Administrator PowerShell terminal."
}

$mosquittoDir = "C:\Program Files\Mosquitto"
$confPath = Join-Path $mosquittoDir "mosquitto.conf"
$dataDir = Join-Path $mosquittoDir "data"
$passwdPath = Join-Path $mosquittoDir "passwd"

if (-not (Test-Path $confPath)) {
    throw "Mosquitto config not found at $confPath"
}

$backupPath = "$confPath.bak.$(Get-Date -Format 'yyyyMMddHHmmss')"
Copy-Item -Path $confPath -Destination $backupPath -Force
Write-Host "Backed up original config to $backupPath"

if (-not (Test-Path $dataDir)) {
    New-Item -ItemType Directory -Path $dataDir | Out-Null
}

$authBlock = ""
if ($Username) {
    Write-Host "Creating/updating Mosquitto password file for user '$Username'..."
    & (Join-Path $mosquittoDir "mosquitto_passwd.exe") -c $passwdPath $Username
    # mosquitto_passwd restricts file ACLs to the creating user only; grant
    # NT AUTHORITY\SYSTEM read access so the Windows service can read it.
    & icacls.exe $passwdPath /grant "NT AUTHORITY\SYSTEM:(R)" | Out-Null
    $authBlock = @"
allow_anonymous false
password_file $passwdPath
"@
} elseif ($AllowAnonymousForTest) {
    $authBlock = "allow_anonymous true"
} else {
    throw "Specify either -Username <name> (recommended) or -AllowAnonymousForTest."
}

$configContent = @"
# Managed by iot_data_ingestion\setup_mosquitto_lan.ps1
listener 1883 0.0.0.0
persistence true
persistence_location $dataDir\
$authBlock
"@

Set-Content -Path $confPath -Value $configContent -Encoding ASCII

$ruleName = "Mosquitto MQTT Broker (LAN 1883)"
if (-not (Get-NetFirewallRule -DisplayName $ruleName -ErrorAction SilentlyContinue)) {
    New-NetFirewallRule `
        -DisplayName $ruleName `
        -Direction Inbound `
        -Protocol TCP `
        -LocalPort 1883 `
        -Profile Private,Domain `
        -Action Allow | Out-Null
    Write-Host "Added Windows Firewall rule for TCP port 1883 (Private/Domain)."
}

Restart-Service -Name "mosquitto" -Force
Get-Service -Name "mosquitto"
Write-Host "Mosquitto is now listening on LAN port 1883."
