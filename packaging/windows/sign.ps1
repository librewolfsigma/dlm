# Authenticode signing helper for Windows release artifacts (Phase 6).
#
# Signs the release binaries and the Inno Setup installer with an EV/OV
# certificate from the Windows certificate store, or from a PFX when
# SEAWAY_SIGN_PFX is set. Signing is skipped when no certificate is configured
# so unsigned CI builds keep working.
#
# Usage:
#   powershell -ExecutionPolicy Bypass -File packaging\windows\sign.ps1 `
#     -Files dist\dlm-daemon.exe,dist\dlm-cli.exe,dist\dlm-native-host.exe `
#            ,dist\dlm-ui-qt.exe,dist\Seaway-Setup-0.0.1.exe
#   # Environment (optional):
#   #   SEAWAY_SIGN_PFX=C:\certs\seaway.pfx      SEAWAY_SIGN_PFX_PASS=...   (file-based)
#   #   SEAWAY_SIGN_SUBJECT="Seaway Project"     (store-based lookup by subject)
#   #   SEAWAY_SIGN_TS_URL=http://timestamp.digicert.com
#   # Legacy DLM_SIGN_* variables keep working as fallbacks for existing setups.

param(
    [Parameter(Mandatory = $true)]
    [string[]]$Files
)

$ErrorActionPreference = "Stop"

function Get-SignEnv($Name) {
    $new = "SEAWAY_SIGN_$Name"
    $old = "DLM_SIGN_$Name"
    if ([Environment]::GetEnvironmentVariable($new)) { return [Environment]::GetEnvironmentVariable($new) }
    return [Environment]::GetEnvironmentVariable($old)
}

$TsUrl = if (Get-SignEnv "TS_URL") { Get-SignEnv "TS_URL" } else { "http://timestamp.digicert.com" }

$PfxPath = Get-SignEnv "PFX"
$PfxPass = Get-SignEnv "PFX_PASS"
$Subject = Get-SignEnv "SUBJECT"

$SetParams = @()
if ($PfxPath) {
    if (-not (Test-Path $PfxPath)) {
        Write-Error "SEAWAY_SIGN_PFX (or legacy DLM_SIGN_PFX) points to a missing PFX file: $PfxPath"
    }
    $SetParams += @("/f", $PfxPath)
    if ($PfxPass) {
        $SetParams += @("/p", $PfxPass)
    }
} elseif ($Subject) {
    $SetParams += @("/n", $Subject)
} else {
    Write-Host "No SEAWAY_SIGN_PFX / SEAWAY_SIGN_SUBJECT (or legacy DLM_SIGN_*) configured; skipping signing."
    exit 0
}

$Signtool = Get-Command signtool.exe -ErrorAction SilentlyContinue
if (-not $Signtool) {
    $KitRoots = Get-ChildItem "C:\Program Files (x86)\Windows Kits\10\bin" -Directory -ErrorAction SilentlyContinue |
        Sort-Object Name -Descending
    foreach ($root in $KitRoots) {
        $candidate = Join-Path $root.FullName "x64\signtool.exe"
        if (Test-Path $candidate) { $Signtool = $candidate; break }
    }
}
if (-not $Signtool) {
    Write-Error "signtool.exe not found; install the Windows SDK."
}

foreach ($file in $Files) {
    if (-not (Test-Path $file)) {
        Write-Error "Artifact to sign not found: $file"
    }
    Write-Host "Signing $file ..."
    & $Signtool sign @SetParams "/fd" "sha256" "/td" "sha256" "/tr" $TsUrl $file
    if ($LASTEXITCODE -ne 0) {
        Write-Error "signtool failed for $file (exit $LASTEXITCODE)"
    }
}

Write-Host "Signing complete."
