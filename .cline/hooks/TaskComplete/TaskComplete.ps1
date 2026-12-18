# Cline TaskComplete hook (workspace-local): lint only changed Python files.
# Input: JSON on stdin. Output: JSON on stdout. {"cancel":true,"errorMessage":...} blocks completion.
#
# NOTE on stdin (verified 2026-12-11 on this machine): under Windows PowerShell 5.1,
# [Console]::In.ReadToEnd() can return EMPTY when the host pipes the payload via a
# subprocess stdin stream — the payload is lost, so $input ends up $null. The previous
# version then fell back to the host process's cwd (the user's home directory, not a
# git repo) and silently passed with zero files checked. To stay robust:
#   1. Read via $input (pipeline objects) — works when the host passes the payload
#      as pipeline input to powershell.exe -File.
#   2. Never trust a payload cwd that is not a git workspace; fall back to the repo
#      root derived from this script's own location (.cline/hooks/TaskComplete/).
#   3. If we still cannot locate a git repo, fail OPEN (never block completion on
#      hook infrastructure failure) — same policy as the catch block below.
$ErrorActionPreference = 'Continue'
$raw = [Console]::In.ReadToEnd()
$payload = $null
try { if ($raw) { $payload = $raw | ConvertFrom-Json } } catch { $payload = $null }
if (-not $payload) {
    try {
        # Under `powershell.exe -File`, piped stdin arrives as individual [char]
        # objects (verified on this machine), so $input[0] is just "{". Reassemble
        # every piped item into one string before parsing.
        $parts = @($input) | Where-Object { $_ -ne $null } | ForEach-Object { [string]$_ }
        $joined = ($parts -join '')
        if ($joined) { $payload = $joined | ConvertFrom-Json }
    } catch { $payload = $null }
}
$cwd = $null
if ($payload -and $payload.cwd) { $cwd = [string]$payload.cwd }
if (-not $cwd -or -not (Test-Path -LiteralPath (Join-Path $cwd '.git'))) {
    # Script lives at <repo>/.cline/hooks/TaskComplete/<script>; repo root is 3 levels up.
    $scriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
    $repoRoot = Split-Path -Parent (Split-Path -Parent (Split-Path -Parent $scriptDir))
    if ($repoRoot -and (Test-Path -LiteralPath (Join-Path $repoRoot '.git'))) { $cwd = $repoRoot }
}
if (-not $cwd) { $cwd = (Get-Location).Path }

function Emit-Cancel([string]$msg) {
    $obj = @{ cancel = $true; errorMessage = $msg }
    Write-Output ($obj | ConvertTo-Json -Compress)
    exit 0
}
function Emit-Pass {
    Write-Output '{"cancel":false}'
    exit 0
}

Push-Location $cwd
try {
    # Workspace has no pyproject.toml before the Ruff merge lands; if present
    # it is the source of truth, otherwise Ruff defaults apply (still useful).
    $changed = @()
    $tracked = git diff --name-only HEAD -- '*.py' 2>$null
    if ($LASTEXITCODE -eq 0 -and $tracked) { $changed += $tracked }
    $untracked = git ls-files --others --exclude-standard -- '*.py' 2>$null
    if ($LASTEXITCODE -eq 0 -and $untracked) { $changed += $untracked }
    $files = @($changed | Sort-Object -Unique | Where-Object { $_ -and (Test-Path -LiteralPath $_) })
    if ($files.Count -eq 0) { Emit-Pass }

    $checkOut = & py -3.12 -m ruff check @files 2>&1 | Out-String
    $checkCode = $LASTEXITCODE
    $fmtOut = & py -3.12 -m ruff format --check @files 2>&1 | Out-String
    $fmtCode = $LASTEXITCODE

    if ($checkCode -ne 0 -or $fmtCode -ne 0) {
        $detail = "Ruff gate failed on changed Python files: $($files -join ', ')`n--- ruff check (exit $checkCode) ---`n$checkOut`n--- ruff format --check (exit $fmtCode) ---`n$fmtOut`nFix the issues (py -3.12 -m ruff check --fix / ruff format) and finish again."
        Emit-Cancel $detail
    }
    Emit-Pass
}
catch {
    # Never block completion on hook infrastructure failure itself.
    Emit-Pass
}
finally {
    Pop-Location
}
