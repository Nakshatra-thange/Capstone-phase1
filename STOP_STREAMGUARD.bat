@echo off
setlocal EnableExtensions
title StreamGuard - Stop
set "ROOT=%~dp0"
echo Stopping StreamGuard processes (consumer, dashboard, replayer)...
powershell -NoProfile -Command ^
  "$ports=@(8080,5173); foreach($p in $ports){ Get-NetTCPConnection -State Listen -LocalPort $p -ErrorAction SilentlyContinue | ForEach-Object { $proc=Get-CimInstance Win32_Process -Filter ('ProcessId='+$_.OwningProcess); $cl=[string]$proc.CommandLine; if($cl -match 'consumer_v2|demo_without_docker|vite'){ Write-Host ('  stopping '+$proc.Name+' (PID '+$proc.ProcessId+') on port '+$p); Stop-Process -Id $proc.ProcessId -Force } else { Write-Host ('  port '+$p+' is used by another program ('+$proc.Name+', PID '+$proc.ProcessId+') - left running') } } }; Get-CimInstance Win32_Process | Where-Object { $_.CommandLine -match 'darpa_replayer' } | ForEach-Object { Stop-Process -Id $_.ProcessId -Force }"
if exist "%ROOT%logs\consumer.ready" del "%ROOT%logs\consumer.ready"
echo Stopping Docker containers (data volume is kept)...
docker compose -f "%ROOT%Backend-N\docker-compose.yml" down
echo Done.
pause
endlocal
