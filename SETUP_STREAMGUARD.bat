@echo off
setlocal EnableExtensions
title StreamGuard - One-time setup
set "ROOT=%~dp0"
cd /d "%ROOT%"
echo [1/3] Creating Python virtual environment (.venv)...
python -m venv .venv || ( echo ERROR: python -m venv failed. & pause & exit /b 1 )
echo [2/3] Installing Python packages...
".venv\Scripts\python.exe" -m pip install --upgrade pip
".venv\Scripts\python.exe" -m pip install -r Backend-N\consumer\requirements.txt -r Backend-N\ingestion\requirements.txt || ( echo ERROR: pip failed. & pause & exit /b 1 )
echo [3/3] Installing dashboard packages...
cd frontend
call npm.cmd install || ( echo ERROR: npm install failed. & pause & exit /b 1 )
echo.
echo Setup complete. Run START_STREAMGUARD.bat
pause
endlocal
