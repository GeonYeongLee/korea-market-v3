@echo off
echo ============================================================
echo   NQ Quad-Alpha V1 Live Runner (IBKR 1m Feed + Mock Default)
echo   Default broker: --broker mock (zero real orders sent)
echo   For IBKR Paper: --broker ibkr --port 7497
echo   For Real KIS:   --broker kis --yes
echo ============================================================
where py >nul 2>&1
if %errorlevel%==0 (
    set "PY_CMD=py -3.12"
) else (
    set "PY_CMD=python"
)
set "NQ_BROKER_TYPE=mock"
set "NQ_BROKER_ARG=--broker mock"
echo %* | findstr /i "--broker" >nul && set "NQ_BROKER_ARG="
echo %* | findstr /i "kis" >nul && echo %* | findstr /i "--broker" >nul && set "NQ_BROKER_TYPE=kis"
echo %* | findstr /i "ibkr" >nul && echo %* | findstr /i "--broker" >nul && set "NQ_BROKER_TYPE=ibkr"

%PY_CMD% main.py nq-check-live --broker %NQ_BROKER_TYPE%
if errorlevel 1 (
    echo [ERROR] Pre-flight check failed. Aborting live launch.
    pause
    exit /b 1
)
%PY_CMD% main.py nq-live %NQ_BROKER_ARG% %*
pause
