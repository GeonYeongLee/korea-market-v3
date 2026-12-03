@echo off
echo ============================================================
echo   NQ Quad-Alpha V1 Live Runner (IBKR Feed + KIS Futures)
echo   Default mode: --dry-run (pass --yes explicitly for real orders)
echo ============================================================
where py >nul 2>&1
if %errorlevel%==0 (
    set "PY_CMD=py -3.12"
) else (
    set "PY_CMD=python"
)
%PY_CMD% main.py nq-check-live
if errorlevel 1 (
    echo [ERROR] Pre-flight check failed. Aborting live launch.
    pause
    exit /b 1
)
set "NQ_MODE_ARGS=--dry-run"
echo %* | findstr /i "--yes" >nul && set "NQ_MODE_ARGS="
%PY_CMD% main.py nq-live %NQ_MODE_ARGS% %*
pause
