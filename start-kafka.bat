@echo off
chcp 65001 >nul
setlocal

REM ============================================================
REM  只启动 Kafka（当 RocketMQ 已在运行、只需补起 Kafka 时使用）
REM ============================================================

set "JAVA_HOME=T:\Java\jdk11"
set "KAFKA_HOME=T:\seckill-mq\kafka"
set "KAFKA_HEAP_OPTS=-Xmx512m -Xms256m"

echo ==================================================
echo   启动 Kafka
echo ==================================================
echo.

if not exist "%KAFKA_HOME%\bin\windows\kafka-server-start.bat" (
    echo [错误] 找不到 Kafka：%KAFKA_HOME%
    pause
    exit /b 1
)

REM 已运行则直接退出，避免端口/文件锁冲突
netstat -ano | findstr /C:":9092" | findstr "LISTENING" >nul 2>&1
if not errorlevel 1 (
    echo [跳过] Kafka 已在运行（9092 端口已监听）
    echo.
    pause
    exit /b 0
)

echo 正在启动 Kafka (9092)，窗口保持打开...
echo 关闭此窗口即停止 Kafka。
echo.

cd /d "%KAFKA_HOME%"
call bin\windows\kafka-server-start.bat config\kraft\server.properties

echo.
echo Kafka 进程已退出。
pause
