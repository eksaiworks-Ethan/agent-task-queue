@echo off
rem Double-click to start the Agent Task Queue daemon (AppSheet intake included).
call "%~dp0run.bat" daemon start
set RC=%errorlevel%
rem run.bat already pauses on failure; pause here only on success.
if %RC%==0 pause
exit /b %RC%
