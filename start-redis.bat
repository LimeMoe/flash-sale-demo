@echo off
chcp 65001 >nul
cd /d "%~dp0tools"
echo Starting Redis on port 6379 ...
echo Close this window to stop Redis.
redis-server.exe redis.windows.conf
pause
