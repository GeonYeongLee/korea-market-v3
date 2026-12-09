# Cline TaskComplete hook (workspace-local): lint only changed Python files.
# Input: JSON on stdin. Output: JSON on stdout. {"cancel":true,"errorMessage":...} blocks completion.
$ErrorActionPreference = 'Continue'
$raw = [Console]::In.ReadToEnd()
$input = $null
try { if ($raw) { $input = $raw | ConvertFrom-Json } } catch { $input = $null }
$cwd = $null
if ($input -and $input.cwd) { $cwd = [string]$input.cwd }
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
