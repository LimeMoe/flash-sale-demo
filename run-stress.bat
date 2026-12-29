@echo off
chcp 65001 >nul
cd /d "%~dp0"
set PYTHONIOENCODING=utf-8
echo.
echo   v1         有超卖漏洞的版本（复现问题）
echo   v2         Redis Lua 修复版（证明问题解决了）
echo   v3         Redis 队列异步削峰版
echo   v4         RocketMQ 异步削峰版
echo   ratelimit  同一个用户连点 30 次，验证限流
echo   idem       同一个 requestId 发两次，看幂等
echo   reconcile  三方对账
echo.
echo   用法：run-stress.bat v2 3000 200
echo.
if "%~1"=="" (
    python stress\stress.py v1 3000 200
) else (
    python stress\stress.py %*
)
echo.
pause
