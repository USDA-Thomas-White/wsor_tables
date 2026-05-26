
# -------------------------------------------------------------------
# WSOR Tables Setup and Update Script (Full Version)
# Includes: Logging, Optional Desktop Shortcut, Idempotent venv Setup
# -------------------------------------------------------------------

param(
    [switch]$CreateShortcut,   # force-create the desktop shortcut
    [switch]$NoShortcut,       # force-skip creating the desktop shortcut
    [switch]$ResetFirstRun     # delete the first-run marker and reprompt
)

$ErrorActionPreference = "Stop"
$projectRoot = $PSScriptRoot

# -------------------------------------------------------------------
# Logging Setup
# -------------------------------------------------------------------
$logDir = Join-Path $projectRoot "logs"
if (-not (Test-Path $logDir)) { New-Item -ItemType Directory -Path $logDir | Out-Null }
$logFile = Join-Path $logDir "wsor_tables.log"

Function Write-Log {
    param(
        [Parameter(Mandatory=$true)][string]$Message,
        [ValidateSet("White","Yellow","Green","Red","Cyan")][string]$Color = "White",
        [switch]$NoHost
    )
    $timestamp = (Get-Date).ToString("yyyy-MM-dd HH:mm:ss")
    $logEntry = "[$timestamp] $Message"
    Add-Content -Path $logFile -Value $logEntry
    if (-not $NoHost) { Write-Host $Message -ForegroundColor $Color }
}

Write-Log "WSOR Tables script starting..." -Color Cyan

# -------------------------------------------------------------------
# First-Run Optional Desktop Shortcut
# -------------------------------------------------------------------
$markerPath = Join-Path $projectRoot ".first-run-complete"
if ($ResetFirstRun) { Remove-Item $markerPath -ErrorAction SilentlyContinue }
$firstRun = -not (Test-Path $markerPath)

Function New-DesktopShortcut {
    # 1. Define the dynamic path of the currently executing script
    $ScriptPath =  $PSCommandPath

    # 2. Set the destination path for the shortcut file (e.g., Desktop)
    $ShortcutPath = "$Home\Desktop\Create WSOR tables.lnk"

    # 3. Initialize the Windows Script Host COM Object
    $WshShell = New-Object -ComObject WScript.Shell
    $Shortcut = $WshShell.CreateShortcut($ShortcutPath)

    # 4. Configure properties to launch PowerShell and run this script
    $Shortcut.TargetPath = "powershell.exe"
    $Shortcut.Arguments = "-NoProfile -ExecutionPolicy Bypass -File `"$ScriptPath`""
    $Shortcut.WorkingDirectory = Split-Path -Parent $ScriptPath
    $Shortcut.Description = "Launches this script automatically"
    $Shortcut.IconLocation = "powershell.exe,0"

    # 5. Commit and save the shortcut file to disk
    $Shortcut.Save()

}

$createShortcut = $false
if ($CreateShortcut) {
    $createShortcut = $true
} elseif ($NoShortcut) {
    $createShortcut = $false
} elseif ($firstRun) {
    $answer = Read-Host "Create Desktop shortcut 'Create WSOR Tables'? (Y/N, default: Y)"
    if ([string]::IsNullOrWhiteSpace($answer)) { $answer = "Y" }
    $createShortcut = $answer.Trim().ToUpper().StartsWith("Y")
}

if ($firstRun) { New-Item -ItemType File -Path $markerPath -Force | Out-Null }

if ($createShortcut) {
    $lnk = New-DesktopShortcut
    Write-Log "Desktop shortcut created at $lnk" -Color Green
} else {
    Write-Log "Desktop shortcut creation skipped." -Color Yellow
}

# -------------------------------------------------------------------
# Install uv if missing
# -------------------------------------------------------------------
Write-Log "Checking for uv..." -Color Yellow
$uv = Get-Command "uv" -ErrorAction SilentlyContinue

if (-not $uv) {
    Write-Log "uv not found. Installing..." -Color Yellow
    $installer = Join-Path $env:TEMP "uv_install.ps1"
    Invoke-WebRequest "https://astral.sh/uv/install.ps1" -OutFile $installer
    & $installer

    $env:PATH = [Environment]::GetEnvironmentVariable("PATH","Machine") + ";" +                 [Environment]::GetEnvironmentVariable("PATH","User")

    $uv = Get-Command "uv" -ErrorAction SilentlyContinue
    if (-not $uv) { Write-Log "uv installation failed." -Color Red; throw }
}
Write-Log "uv installed at $($uv.Source)" -Color Green

# -------------------------------------------------------------------
# Virtual Environment Setup
# -------------------------------------------------------------------
$venvPath = ".venv-script"
$env:UV_PROJECT_ENVIRONMENT= $venvPath
$venvFolder= Join-Path $projectRoot $venvPath
if (Test-Path $venvPath) {
    Write-Log ".venv-script already exists. Reusing..." -Color Yellow
} else {
    Write-Log "Creating virtual environment..." -Color Yellow
    uv venv $venvFolder
}

# Activate venv
$activateScript = Join-Path $venvPath "Scripts/Activate.ps1"
Write-Log "Activating venv..." -Color Yellow
. $activateScript

# Install deps
Write-Log "Syncing dependencies with uv sync..." -Color Yellow
uv sync

# -------------------------------------------------------------------
# Change working directory to the "src" directory of the Project Root
# This matches the default behaviour of PyCharm debugger which runs
# files from inside the file's parent directory.
# -------------------------------------------------------------------
$srcPath = Join-Path $projectRoot "src/"
Set-Location -Path $srcPath

# -------------------------------------------------------------------
# Run createTables.py
# -------------------------------------------------------------------
$scriptPath = Join-Path $srcPath "createTables.py"
if (-not (Test-Path $scriptPath)) {
    Write-Log "createTables.py missing!" -Color Red
    throw "Cannot find createTables.py"
}

Write-Log "Running createTables.py..." -Color Cyan
python $scriptPath

Write-Log "WSOR Tables script complete!" -Color Green
