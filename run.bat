@echo off
rem Agent Task Queue launcher for Windows. Agent Task Queue is a Linux app (uses POSIX signals), so it
rem always runs inside WSL, in this folder, via the Windows -> WSL path mapping.
setlocal
where wsl.exe >nul 2>nul
if errorlevel 1 (
    echo Agent Task Queue: wsl.exe not found. Install WSL first. 1>&2
    pause
    exit /b 1
)
if "%~1"=="" (
    wsl.exe --cd "%~dp0." python3 main.py --help
    echo.
    echo Usage: run.bat daemon start ^| add "task" ^| status ^| ls ^| daemon stop
    pause
    exit /b 0
)
wsl.exe --cd "%~dp0." python3 main.py %*
set RC=%errorlevel%
if not %RC%==0 pause
exit /b %RC%
