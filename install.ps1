# Operor installer for Windows — downloads prebuilt binaries from GitHub Releases:
# the operor CLI and operord, the daemon it starts for background runs.
#
# Usage:
#   irm https://raw.githubusercontent.com/uwni/operor/main/install.ps1 | iex
#   install.ps1 -To C:\tools -Version v0.1.0

param(
    [string]$To = "",
    [string]$Version = "",
    [switch]$Help
)

$ErrorActionPreference = "Stop"
$Repo = "uwni/operor"
$BinNames = @("operor.exe", "operord.exe")

function Show-Usage {
    Write-Host @"
Operor installer for Windows

Usage:
    install.ps1 [OPTIONS]

Options:
    -To <dir>        Install directory (default: %LOCALAPPDATA%\Programs\operor)
    -Version <tag>   Install a specific release tag (default: latest)
    -Help            Show this help
"@
}

if ($Help) {
    Show-Usage
    exit 0
}

# Resolve latest version
if (-not $Version) {
    $release = Invoke-RestMethod -Uri "https://api.github.com/repos/$Repo/releases/latest"
    $Version = $release.tag_name
    if (-not $Version) {
        Write-Error "Could not determine latest release; pass -Version explicitly"
        exit 1
    }
}

# Resolve install directory
if (-not $To) {
    $To = Join-Path $env:LOCALAPPDATA "Programs\operor"
}

$Target = "x86_64-windows"
$Archive = "operor-$Version-$Target.zip"
$Url = "https://github.com/$Repo/releases/download/$Version/$Archive"

Write-Host "  target:  $Target"
Write-Host "  version: $Version"
Write-Host "  url:     $Url"
Write-Host "  dest:    $To"
Write-Host ""

# Download
$TmpDir = Join-Path ([System.IO.Path]::GetTempPath()) ("operor-install-" + [guid]::NewGuid().ToString("N"))
New-Item -ItemType Directory -Path $TmpDir -Force | Out-Null

try {
    $ArchivePath = Join-Path $TmpDir $Archive
    Write-Host "Downloading $Archive ..."
    Invoke-WebRequest -Uri $Url -OutFile $ArchivePath -UseBasicParsing

    # Extract
    $ExtractDir = Join-Path $TmpDir "extract"
    Expand-Archive -Path $ArchivePath -DestinationPath $ExtractDir -Force

    # Install
    if (-not (Test-Path $To)) {
        New-Item -ItemType Directory -Path $To -Force | Out-Null
    }
    $Installed = @()
    foreach ($BinName in $BinNames) {
        $Source = Join-Path $ExtractDir $BinName
        # Releases before operord existed contain only operor.exe.
        if (-not (Test-Path $Source)) { continue }
        try {
            Copy-Item $Source (Join-Path $To $BinName) -Force
        }
        catch {
            Write-Error "Could not replace $To\$BinName; it may be running. Stop it (for operord: operor daemon stop) and run the installer again."
            exit 1
        }
        $Installed += $BinName
    }

    Write-Host ""
    Write-Host "Installed $Version to ${To}: $($Installed -join ', ')"
}
finally {
    Remove-Item -Recurse -Force $TmpDir -ErrorAction SilentlyContinue
}

# PATH hint
$UserPath = [Environment]::GetEnvironmentVariable("Path", "User")
if ($UserPath -notlike "*$To*") {
    Write-Host ""
    Write-Host "NOTE: $To is not in your PATH."
    Write-Host "Add it with:"
    Write-Host ""
    Write-Host "  [Environment]::SetEnvironmentVariable('Path', `"$To;`$env:Path`", 'User')"
    Write-Host ""
}
