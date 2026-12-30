<#
.SYNOPSIS
One-shot local development environment launcher for the DBA-System stack.

.DESCRIPTION
Starts docker postgres, the FastAPI backend (uvicorn, .env.test), and the Preact
frontend (Vite dev server) as background processes with file-redirected logs.
Waits until each responds HTTP 200 before printing the status.

Zero-cost by design: .env.test holds no paid API keys — every integration runs
in its existing mock/log-only mode.

.PARAMETER Stop
Kill the dev servers (must be the same process that started them).

.EXAMPLE
.\scripts\dev.ps1
#>
param([switch] $Stop)

$ErrorActionPreference = "Stop"

$BackendDir  = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
$FrontendDir = (Resolve-Path (Join-Path $BackendDir "..\frontend")).Path
if (-not (Test-Path (Join-Path $FrontendDir "package.json"))) {
    throw "frontend/ repo not found at $FrontendDir — expected sibling of backend/"
}
if (-not (Test-Path (Join-Path $BackendDir ".env.test"))) {
    throw "backend/.env.test missing — create it from .env.test.example (see docs/DEVELOPMENT_ENVIRONMENT.md)"
}

$logDir = Join-Path $env:TEMP "dba-dev"
New-Item -ItemType Directory -Path $logDir -Force | Out-Null
$beOut  = Join-Path $logDir "backend.out.log"
$beErr  = Join-Path $logDir "backend.err.log"
$feOut  = Join-Path $logDir "frontend.out.log"
$feErr  = Join-Path $logDir "frontend.err.log"

# ── stop mode ────────────────────────────────────────────────────────────────
if ($Stop) {
    foreach ($port in 8000, 5173) {
        Get-NetTCPConnection -LocalPort $port -State Listen -ErrorAction SilentlyContinue |
            ForEach-Object { Write-Host "Killing PID $($_.OwningProcess) on :$port"; Stop-Process -Id $_.OwningProcess -Force }
    }
    Write-Host "Dev stack stopped. Logs remain in $logDir"
    return
}

# ── 1. docker postgres ───────────────────────────────────────────────────────
$container = docker ps --filter "name=dba_postgres_test" --format "{{.Names}}" 2>$null
if (-not $container) {
    Write-Host "Starting docker container dba_postgres_test ..."
    docker start dba_postgres_test | Out-Null
} else {
    Write-Host "docker dba_postgres_test is running."
}

# ── 2. clear stale processes on the dev ports ────────────────────────────────
foreach ($port in 8000, 5173) {
    Get-NetTCPConnection -LocalPort $port -State Listen -ErrorAction SilentlyContinue |
        ForEach-Object { Write-Host "Killing stale process $($_.OwningProcess) on :$port"; Stop-Process -Id $_.OwningProcess -Force }
}

# ── 3. backend: uvicorn, unbuffered, .env.test ───────────────────────────────
Remove-Item -Force $beOut, $beErr -ErrorAction SilentlyContinue
$env:DOTENV_FILE  = ".env.test"
$env:APP_ENV = "test"
$env:PYTHONUNBUFFERED = "1"
if (-not $env:WEASYPRINT_DLL_DIRECTORIES -and (Test-Path "C:\msys64\ucrt64\bin")) {
    $env:WEASYPRINT_DLL_DIRECTORIES = "C:\msys64\ucrt64\bin"
}
$pyExe = Join-Path $BackendDir "venv\Scripts\python.exe"
Start-Process -FilePath $pyExe `
    -ArgumentList "-u", "-m", "uvicorn", "main:app", "--port", "8000" `
    -WorkingDirectory $BackendDir -NoNewWindow `
    -RedirectStandardOutput $beOut -RedirectStandardError $beErr | Out-Null
Write-Host "Backend starting (logs: $beOut) ..."

# ── 4. frontend: Vite dev server ─────────────────────────────────────────────
Remove-Item -Force $feOut, $feErr -ErrorAction SilentlyContinue
Start-Process -FilePath "cmd.exe" `
    -ArgumentList "/c", "npm run dev" `
    -WorkingDirectory $FrontendDir -NoNewWindow `
    -RedirectStandardOutput $feOut -RedirectStandardError $feErr | Out-Null
Write-Host "Frontend starting (logs: $feOut) ..."

# ── 5. health checks: HTTP 200 only (no fragile log-text dependency) ──────────
function Wait-Http($url, $name, $timeoutSec = 90) {
    $deadline = (Get-Date).AddSeconds($timeoutSec)
    while ((Get-Date) -lt $deadline) {
        try {
            $r = Invoke-WebRequest $url -UseBasicParsing -TimeoutSec 2
            if ($r.StatusCode -eq 200) {
                Write-Host "OK  $name ($url)"
                return $true
            }
        } catch {}
        Start-Sleep -Milliseconds 1500
    }
    Write-Host "FAIL $name ($url) after ${timeoutSec}s — check logs in $logDir"
    return $false
}

$beOk = Wait-Http "http://localhost:8000/" "backend"
$feOk = Wait-Http "http://localhost:5173/" "frontend" 90

Write-Host ""
if ($beOk -and $feOk) {
    Write-Host "Dev environment ready."
    Write-Host "  Frontend: http://localhost:5173"
    Write-Host "  Backend:  http://localhost:8000/docs"
    Write-Host "  Login:    admin / SEED_ADMIN_PASSWORD in backend\.env.test"
} else {
    Write-Host "One or both servers timed out. Logs: $logDir"
}