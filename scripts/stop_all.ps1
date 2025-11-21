# Stop background API and Frontend started by start_all.ps1
$root = Split-Path -Parent $PSScriptRoot
$run = Join-Path $root '.run'

function Stop-ByPidFile($name) {
  $pidFile = Join-Path $run $name
  if (Test-Path $pidFile) {
    $pid = Get-Content $pidFile | Select-Object -First 1
    if ($pid) {
      try { Stop-Process -Id [int]$pid -Force -ErrorAction Stop } catch {}
    }
    Remove-Item $pidFile -Force -ErrorAction SilentlyContinue
  }
}

Stop-ByPidFile 'api.pid'
Stop-ByPidFile 'web.pid'
Write-Host 'Stopped API and Frontend (if running).'
