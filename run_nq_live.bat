@echo off
echo ============================================================
echo   NQ Quad-Alpha V1 Live Runner (IBKR Feed + KIS Futures)
echo ============================================================
python main.py nq-check-live
if errorlevel 1 (
    echo [ERROR] Pre-flight check failed. Aborting live launch.
    pause
    exit /b 1
)
python main.py nq-live --yes %*
pause
