# Universal Windows installer for adb-share
# Usage: irm https://raw.githubusercontent.com/zenzer0s/adb-share/main/install.ps1 | iex

$ErrorActionPreference = "Stop"

$Repo = if ($env:ADB_SHARE_REPO) { $env:ADB_SHARE_REPO } else { "zenzer0s/adb-share" }
$Version = if ($env:ADB_SHARE_VERSION) { $env:ADB_SHARE_VERSION } else { "latest" }
$InstallDir = if ($env:ADB_SHARE_INSTALL_DIR) { $env:ADB_SHARE_INSTALL_DIR } else { Join-Path $env:LOCALAPPDATA "adb-share" }
$BinPath = Join-Path $InstallDir "adb-share.exe"

if ($Version -eq "latest") {
    $Url = "https://github.com/$Repo/releases/latest/download/adb-share-windows-x86_64.exe"
} else {
    $Url = "https://github.com/$Repo/releases/download/$Version/adb-share-windows-x86_64.exe"
}

Write-Host "Installing adb-share to $InstallDir..."
New-Item -ItemType Directory -Force -Path $InstallDir | Out-Null

Write-Host "Downloading $Url..."
Invoke-WebRequest -Uri $Url -OutFile $BinPath -UseBasicParsing

$UserPath = [Environment]::GetEnvironmentVariable("Path", "User")
if (-not ($UserPath -split ";" | Where-Object { $_ -eq $InstallDir })) {
    $NewPath = if ([string]::IsNullOrEmpty($UserPath)) { $InstallDir } else { "$UserPath;$InstallDir" }
    [Environment]::SetEnvironmentVariable("Path", $NewPath, "User")
    $env:Path = "$env:Path;$InstallDir"
    Write-Host "Added $InstallDir to your User PATH (restart your terminal if needed)."
}

Write-Host ""
Write-Host "Installed successfully: $BinPath"
& $BinPath --version
