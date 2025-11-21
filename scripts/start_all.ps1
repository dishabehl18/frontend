# Simple start script for local desktop run
# - Starts FastAPI backend on :8000
# - Starts Next.js frontend on :3000
# - Opens the browser

$ErrorActionPreference = 'Stop'

$root = Split-Path -Parent $PSScriptRoot
$api = Join-Path $root 'services\api'
$web = Join-Path $root 'webapp'
$run = Join-Path $root '.run'
if (!(Test-Path $run)) { New-Item -ItemType Directory -Path $run | Out-Null }

# Backend
Write-Host 'Starting backend (FastAPI)...'
Push-Location $api
if (!(Test-Path '.venv')) {
  & "C:\Users\Victus\AppData\Local\Programs\Python\Python312\python.exe" -m venv .venv
}
& .\.venv\Scripts\python.exe -m pip install -r requirements.txt | Out-Null

# Start uvicorn in background
$apiCmd = '"' + (Join-Path (Join-Path $api '.venv\Scripts') 'python.exe') + '" -m uvicorn main:app --host 0.0.0.0 --port 8000'
$apiProc = Start-Process -FilePath powershell -ArgumentList "-NoLogo -NoProfile -Command $apiCmd" -WindowStyle Minimized -PassThru
$apiProc.Id | Out-File -FilePath (Join-Path $run 'api.pid') -Encoding ascii -Force
Pop-Location

Start-Sleep -Seconds 2

# Frontend
Write-Host 'Starting frontend (Next.js)...'
Push-Location $web
if (!(Test-Path 'node_modules')) {
  & "C:\Program Files\nodejs\npm.cmd" install
}
$env:NEXT_PUBLIC_API_URL = 'http://localhost:8000'
$webProc = Start-Process -FilePath "C:\Program Files\nodejs\npm.cmd" -ArgumentList 'run dev' -WorkingDirectory $web -WindowStyle Minimized -PassThru
$webProc.Id | Out-File -FilePath (Join-Path $run 'web.pid') -Encoding ascii -Force
Pop-Location

Start-Sleep -Seconds 2

# Open browser
Start-Process 'http://localhost:3000'

Write-Host 'Backend PID:' $apiProc.Id
Write-Host 'Frontend PID:' $webProc.Id
Write-Host 'Dashboard: http://localhost:3000'
