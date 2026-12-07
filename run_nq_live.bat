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
set "NQ_DRY_RUN="
set "NQ_CHECK_HOST="
set "NQ_CHECK_PORT="
set "NQ_HAS_BROKER_FLAG="

:parse_args
if "%~1"=="" goto done_args
if /i "%~1"=="--broker" (
    set "NQ_HAS_BROKER_FLAG=1"
    if not "%~2"=="" (
        set "NQ_BROKER_TYPE=%~2"
        shift
    )
    shift
    goto parse_args
)
if /i "%~1"=="--host" (
    if not "%~2"=="" (
        set "NQ_CHECK_HOST=--host %~2"
        shift
    )
    shift
    goto parse_args
)
if /i "%~1"=="--port" (
    if not "%~2"=="" (
        set "NQ_CHECK_PORT=--port %~2"
        shift
    )
    shift
    goto parse_args
)
if /i "%~1"=="--dry-run" (
    set "NQ_DRY_RUN=1"
    shift
    goto parse_args
)
shift
goto parse_args

:done_args
if defined NQ_DRY_RUN set "NQ_BROKER_TYPE=mock"
set "NQ_BROKER_ARG=--broker mock"
if defined NQ_HAS_BROKER_FLAG set "NQ_BROKER_ARG="

%PY_CMD% main.py nq-check-live --broker %NQ_BROKER_TYPE% %NQ_CHECK_HOST% %NQ_CHECK_PORT%
if errorlevel 1 (
    echo [ERROR] Pre-flight check failed. Aborting live launch.
    pause
    exit /b 1
)
%PY_CMD% main.py nq-live %NQ_BROKER_ARG% %*
pause
