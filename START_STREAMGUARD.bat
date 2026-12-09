@echo off
setlocal EnableExtensions
title StreamGuard - Launcher

REM ---------------------------------------------------------------
REM Starts: Docker (Redpanda, PostgreSQL/TimescaleDB, Redis) ->
REM         MIDAS consumer + WebSocket (port 8080) -> React dashboard
REM         (port 5173) -> DARPA replay.
REM Never starts a duplicate: if a port is already taken it stops and
REM tells you what to do (see STOP_STREAMGUARD.bat).
REM Edit the DATASET lines below to replay a different file.
REM ---------------------------------------------------------------
set "ROOT=%~dp0"
set "BACKEND=%ROOT%Backend-N"
set "FRONTEND=%ROOT%frontend"
set "LOGDIR=%ROOT%logs"
set "PY=python"
if exist "%ROOT%.venv\Scripts\python.exe" set "PY=%ROOT%.venv\Scripts\python.exe"

set "DATASET=.\data\darpa_eval_60000_79999.csv"
set "GROUNDTRUTH=.\data\darpa_eval_ground_truth_60000_79999.csv"
set "EVENTS=20000"
set "RATE=200"

if not exist "%LOGDIR%" mkdir "%LOGDIR%"
echo.
echo ==========================================
echo        STREAMGUARD LAUNCHER
echo ==========================================

if not exist "%BACKEND%\docker-compose.yml" ( echo ERROR: keep this file in the project root. & goto fail )
if not exist "%BACKEND%\data\darpa_eval_60000_79999.csv" ( echo ERROR: evaluation dataset missing. & goto fail )
where docker >nul 2>nul || ( echo ERROR: Docker not found. Start/install Docker Desktop. & goto fail )
if "%PY%"=="python" (
    where python >nul 2>nul || ( echo ERROR: Python not found in PATH. & goto fail )
) else (
    if not exist "%PY%" ( echo ERROR: Virtual environment Python not found. Run SETUP_STREAMGUARD.bat. & goto fail )
)
where npm.cmd >nul 2>nul || ( echo ERROR: npm.cmd not found. Install Node.js 20+. & goto fail )

"%PY%" -c "import kafka, psycopg2, websockets" >nul 2>nul
if errorlevel 1 ( echo ERROR: Python packages missing. Run SETUP_STREAMGUARD.bat once. & goto fail )
if not exist "%FRONTEND%\node_modules" ( echo ERROR: frontend packages missing. Run SETUP_STREAMGUARD.bat once. & goto fail )

REM ---- duplicate-process guard (consumer WebSocket port) ----
powershell -NoProfile -Command "if (Get-NetTCPConnection -State Listen -LocalPort 8080 -ErrorAction SilentlyContinue) { exit 1 }"
if errorlevel 1 (
  echo ERROR: port 8080 is already in use ^(an old StreamGuard consumer, or another program^).
  echo        Run STOP_STREAMGUARD.bat, then start again.
  goto fail
)

echo [1/4] Starting Docker infrastructure ^(waits until healthy^)...
docker compose -f "%BACKEND%\docker-compose.yml" up -d --wait
if errorlevel 1 ( echo ERROR: Docker Compose failed. Is Docker Desktop running? & goto fail )

echo [2/4] Starting MIDAS consumer...
if exist "%LOGDIR%\consumer.ready" del "%LOGDIR%\consumer.ready"
start "StreamGuard - MIDAS Consumer" cmd /k "cd /d "%BACKEND%\consumer" && "%PY%" consumer_v2.py"
powershell -NoProfile -Command "for($i=0;$i -lt 60;$i++){ if(Test-Path '%LOGDIR%\consumer.ready'){exit 0}; Start-Sleep 1 }; exit 1"
if errorlevel 1 ( echo ERROR: consumer did not become ready. Read the consumer window. & goto fail )

echo [3/4] Starting dashboard...
powershell -NoProfile -Command "if (Get-NetTCPConnection -State Listen -LocalPort 5173 -ErrorAction SilentlyContinue) { exit 1 }"
if errorlevel 1 (
  echo       Port 5173 already serving - reusing the running dashboard.
) else (
  start "StreamGuard - Frontend" cmd /k "cd /d "%FRONTEND%" && npm.cmd run dev -- --host 127.0.0.1 --port 5173 --strictPort"
  powershell -NoProfile -Command "for($i=0;$i -lt 30;$i++){ if(Get-NetTCPConnection -State Listen -LocalPort 5173 -ErrorAction SilentlyContinue){exit 0}; Start-Sleep 1 }; exit 1"
  if errorlevel 1 ( echo ERROR: dashboard did not start on 5173. & goto fail )
)
start "" "http://127.0.0.1:5173/"
timeout /t 3 /nobreak >nul

echo [4/4] Starting DARPA replay (%EVENTS% events at %RATE%/s)...
start "StreamGuard - DARPA Replay" cmd /k "cd /d "%BACKEND%" && "%PY%" .\ingestion\darpa_replayer.py %DATASET% --rate %RATE% --header no --limit %EVENTS% --ground-truth %GROUNDTRUTH%"

echo.
echo Dashboard: http://127.0.0.1:5173/   ^(replay takes about 100 seconds^)
echo To stop everything: STOP_STREAMGUARD.bat
echo NOTE: restart the consumer ^(STOP then START^) before every new replay.
pause
endlocal
exit /b 0

:fail
echo.
pause
endlocal
exit /b 1
