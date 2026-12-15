@echo off
chcp 65001 >nul
setlocal

REM ============================================================
REM  一键启动三个中间件：RocketMQ NameServer + Broker、Kafka
REM  需要 JDK 11（RocketMQ 5.x 在 JDK 21 上不稳定，所以单独指一个）
REM
REM  ★ 首次使用：把下面三行改成你本机的安装路径
REM ============================================================

set "JAVA_HOME=T:\Java\jdk11"
set "ROCKETMQ_HOME=T:\seckill-mq\rocketmq"
set "KAFKA_HOME=T:\seckill-mq\kafka"

echo ==================================================
echo   启动消息队列（RocketMQ + Kafka）
echo ==================================================
echo.

if not exist "%JAVA_HOME%\bin\java.exe" (
    echo [错误] 找不到 JDK：%JAVA_HOME%
    echo         请把本文件里的 JAVA_HOME 改成你机器上的 JDK 11 目录
    pause
    exit /b 1
)
if not exist "%ROCKETMQ_HOME%\bin\mqnamesrv.cmd" (
    echo [错误] 找不到 RocketMQ：%ROCKETMQ_HOME%
    pause
    exit /b 1
)
if not exist "%KAFKA_HOME%\bin\windows\kafka-server-start.bat" (
    echo [错误] 找不到 Kafka：%KAFKA_HOME%
    pause
    exit /b 1
)

echo [1/4] 启动 RocketMQ NameServer (9876) ...
start "RocketMQ-NameServer" /min cmd /c "cd /d %ROCKETMQ_HOME%\bin && mqnamesrv.cmd"
timeout /t 6 /nobreak >nul

echo [2/4] 启动 RocketMQ Broker (10911) ...
start "RocketMQ-Broker" /min cmd /c "cd /d %ROCKETMQ_HOME%\bin && mqbroker.cmd -n 127.0.0.1:9876 -c %ROCKETMQ_HOME%\conf\broker.conf"
timeout /t 10 /nobreak >nul

echo [3/4] 启动 Kafka (9092) ...
start "Kafka" /min cmd /c "cd /d %KAFKA_HOME% && set ""KAFKA_HEAP_OPTS=-Xmx512m -Xms256m"" && bin\windows\kafka-server-start.bat config\kraft\server.properties"
timeout /t 12 /nobreak >nul

echo [4/4] 预建 RocketMQ Topic ...
cd /d "%ROCKETMQ_HOME%\bin"
call mqadmin.cmd updateTopic -n 127.0.0.1:9876 -c DefaultCluster -t seckill-order-topic >nul 2>&1
call mqadmin.cmd updateTopic -n 127.0.0.1:9876 -c DefaultCluster -t seckill-order-delay-topic >nul 2>&1
call mqadmin.cmd updateTopic -n 127.0.0.1:9876 -c DefaultCluster -t seckill-order-paid-topic >nul 2>&1

echo.
echo ---- 端口检查（应该看到 9876 / 10911 / 9092 三个都在 LISTENING）----
netstat -ano | findstr /C:":9876" /C:":10911" /C:":9092"
echo.
echo 如果三个端口都有，就启动成功了。接下来启动 Spring Boot 应用。
pause
