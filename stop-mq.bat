@echo off
chcp 65001 >nul
setlocal

echo ==================================================
echo   停止消息队列（RocketMQ + Kafka）
echo ==================================================

set "JAVA_HOME=T:\Java\jdk11"
set "ROCKETMQ_HOME=T:\seckill-mq\rocketmq"
set "KAFKA_HOME=T:\seckill-mq\kafka"

echo 正在停止 Kafka ...
if exist "%KAFKA_HOME%\bin\windows\kafka-server-stop.bat" (
    call "%KAFKA_HOME%\bin\windows\kafka-server-stop.bat" >nul 2>&1
)

echo 正在停止 RocketMQ Broker / NameServer ...
if exist "%ROCKETMQ_HOME%\bin\mqshutdown.cmd" (
    call "%ROCKETMQ_HOME%\bin\mqshutdown.cmd" broker >nul 2>&1
    call "%ROCKETMQ_HOME%\bin\mqshutdown.cmd" namesrv >nul 2>&1
)

echo.
echo 剩下的兜底：如果端口还占着，按 PID 结束进程
REM 9093 是 Kafka 的 controller 端口，只杀 9092 会留下残留进程
for /f "tokens=5" %%p in ('netstat -ano ^| findstr /C:":9876" /C:":10911" /C:":9092" /C:":9093" ^| findstr "LISTENING"') do (
    echo   结束进程 PID=%%p
    taskkill /F /PID %%p >nul 2>&1
)

echo.
echo 已停止。
pause
