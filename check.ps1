$ErrorActionPreference = 'Stop'

function Invoke-Check {
    param([string]$Program, [string[]]$Arguments)

    & $Program @Arguments
    if ($LASTEXITCODE -ne 0) {
        throw "$Program $($Arguments -join ' ') failed with exit code $LASTEXITCODE."
    }
}

Push-Location -LiteralPath $PSScriptRoot
try {
    Write-Host '[1/5] Ruff check'
    Invoke-Check 'ruff' @('check', 'src', 'scripts', 'tests')

    Write-Host '[2/5] Backend unittest'
    Invoke-Check 'python' @('-m', 'unittest', 'discover', '-s', 'tests', '-p', 'test_*.py', '-v')

    Write-Host '[3/5] Export and verify OpenAPI schema'
    Invoke-Check 'python' @('scripts/_export_openapi.py')
    Invoke-Check 'git' @('diff', '--exit-code', '--', 'doc/openapi.json')

    Push-Location -LiteralPath 'frontend'
    try {
        Write-Host '[4/5] Frontend typecheck and Vitest'
        Invoke-Check 'npm.cmd' @('run', 'typecheck')
        Invoke-Check 'npm.cmd' @('run', 'test')

        Write-Host '[5/5] Frontend api:check'
        Invoke-Check 'npm.cmd' @('run', 'api:check')
    } finally {
        Pop-Location
    }

    Write-Host 'All checks passed.' -ForegroundColor Green
} finally {
    Pop-Location
}
