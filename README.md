# Flash-Sale 并发秒杀交易系统

基于 **Spring Boot 3 + MySQL 8 + Redis (Lua) + RocketMQ + Kafka** 实现的秒杀交易与异步链路系统。项目按 **v1（漏洞基线）→ v2（同步防超卖）→ v3（Redis 队列削峰）→ v4（RocketMQ + Kafka 完整交易闭环）** 四代演进，围绕并发防超卖、令牌桶限流、请求幂等、异步削峰、延迟关单、事务消息最终一致、异常降级与三方对账给出可复现的代码、测试与压测数据。

> **核心实测结果**（本机 `3000 请求 / 200 并发 / 1000 库存`，HTTP Keep-Alive 长连接）：
> - **防超卖闭环**：超卖由 v1 基线 **+1999 单** 降至 v2/v3/v4 **0 单**；
> - **异步削峰收益**：v3 相对 v2 接单 QPS 由 `727` 提升至 `835`（**+14.9%**），P99 由 `545.1ms` 降至 `269.7ms`（**-50.5%**），后台 `0.28s` 完成 1000 单落库；
> - **延迟关单对账**：v4 压测产生 `1096` 笔凭证并全部落库成功，5s 演示关单窗口到期后 `reconcile` 四方（MySQL 库存、Redis 库存、有效订单数、用户已购表）精确归零（`balanced=True`）；
> - **自动化验证**：**16 项 JUnit 5 + Mockito 单元测试**（`mvn test`）全部通过，3 份 Redis Lua 脚本均经本机 `redis-cli --eval` 实测。

**目录**：[版本演进](#一版本演进与核心卖点) · [系统架构](#二系统架构与五层防线) · [防超卖机理](#三并发超卖复现与双层防超卖机理) · [双 MQ 异步链路](#四双-mq-异步交易与事件链路) · [压测与复盘](#五本机实测压测与工程复盘) · [缺陷修复记录](#六代码审查与可靠性缺陷修复记录) · [验证与快速启动](#七自动化验证与快速启动) · [接口与边界](#八核心接口与已知边界)

---

## 一、版本演进与核心卖点

为了把每一项并发设计的「收益」与「代价」量化出来，项目保留了四代可并行压测的下单入口：

| 版本 | 接口 | 核心链路 | 解决的问题 | 引入的权衡 |
|---|---|---|---|---|
| **v1** | `POST /api/seckill/v1/{id}` | 纯 MySQL `SELECT → UPDATE = stock-1 → INSERT` | 作为无保护基线，稳定复现并发超卖 | 实测卖出 2999 单仍剩 938 库存（+1999 超卖） |
| **v2** | `POST /api/seckill/v2/{id}` | 限流 → 幂等 → `seckill.lua` 预扣 → MySQL 事务落库 | 解决并发超卖、刷接口与重复提交；Redis 断连可降级 MySQL | 同步等待数据库事务，200 并发下争抢 20 个连接，P99 达 545.1ms |
| **v3** | `POST /api/seckill/v3/{id}` | 限流 → 幂等 → `seckill.lua` → Redis `LPUSH` 返 `ticket` | 剥离同步落库耗时，QPS +14.9%、P99 -50.5% | Redis List 缺乏磁盘持久确认、重试退避与死信队列 |
| **v4** | `POST /api/seckill/v4/{id}` | 限流 → 幂等 → `seckill.lua` → RocketMQ 削峰 + 延迟关单 + Kafka 事件 | 补齐消息持久化、重试/DLQ、超时自动关单与支付积分事务闭环 | 同步等 Broker ACK 带来跨进程开销，单机接单 QPS 低于 v3（465 vs 835） |

---

## 二、系统架构与五层防线

![Flash-Sale 系统架构与五层防线](docs/01-系统架构与五层防线.png)

> **图 1 说明**：请求自顶向下经过五层防线，v2 / v3 / v4 共用前三层拦截与底层的 `SeckillService.persistOrder` 事务落库内核，仅在第 ④ 层体现同步与两种异步削峰的架构差异。

| 层级 | 防护目标 | 核心类 / 脚本 | 关键策略与返回码 |
|---|---|---|---|
| **① 限流** | 拦截单用户 / 单 IP 突发刷接口 | `RateLimitService`<br>`lua/rate_limit.lua` | 分布式令牌桶（单用户容量 10、5 req/s；IP 容量 3000/s），v2/v3/v4 全覆盖；拒绝返回 `4009`；Redis 异常 `fail-open` |
| **② 幂等** | 防止超时重试与重复提交扣两次库存 | `IdempotentService` | `SETNX` + TTL(10m) 三态：`__PENDING__`（并发重入返 `4010`）/ 订单号或 ticket（重放原结果）；取消订单按表内 `request_id` 精确删键 |
| **③ 预扣** | 内存中拦截售罄与超限购流量 | `SeckillService`<br>`lua/seckill.lua` | 单线程原子完成未预热(`-1`→`4002`)、限购(`2`→`4003`)、售罄(`1`→`4001`)与 `DECRBY + HINCRBY`；脚本异常抛 `5000` 不静默降级 |
| **④ 落库** | 平衡吞吐延迟与消息可靠性 | `SeckillService.persistOrder`<br>`AsyncOrderService` / `MqOrderService` | `TransactionTemplate` 包裹条件更新与建单；v2 同步事务、v3 Redis List 4 线程消费、v4 RocketMQ 异步消费 + `uk_ticket` 幂等 |
| **⑤ 兜底** | 应对 Redis 故障与异常数据漂移 | `lua/rollback.lua`<br>`ReconcileService` | Redis 断连时 v2 降级纯 MySQL 条件更新；`rollback.lua` 原子回滚且归零 `HDEL`；定时三方对账，支持 `fix=true` 按 DB 真实整数重建 Redis |

---

## 三、并发超卖复现与双层防超卖机理

![并发超卖根因与双层防超卖闭环](docs/02-并发超卖与双层防超卖机理.png)

> **图 2 说明**：左侧展示 v1 在 200 并发下因「先读后写丢失更新」导致卖出 2999 单却仍剩 938 件库存的时序机理；右侧展示 v2–v4 如何通过 Redis Lua、MySQL 事务条件更新与生成列唯一索引构成双保险。

- **为什么保留 MySQL 层条件更新，而不只靠 Redis Lua？**  
  Redis Lua 解决的是**性能与前端挡流**（2000 笔售罄请求在内存直接返回 `4001`，不消耗 HikariCP 20 个数据库连接）；MySQL 层的 `UPDATE t_activity SET available_stock = available_stock - 1 WHERE id = ? AND available_stock >= 1` 与唯一索引解决的是**最终正确性**——即使 Redis 断连降级或缓存异常漂移，InnoDB 行锁条件更新依然保证库存不可能扣为负数。
- **为什么采用 MySQL 8 生成列唯一索引 `uk_user_activity_active`？**  
  若直接对 `(user_id, activity_id)` 建唯一索引，用户超时取消订单后将永远无法重新参与同一活动；改为生成列 `active_flag = IF(status = 2, NULL, 1)` 配合 `UNIQUE KEY (user_id, activity_id, active_flag)`，利用 MySQL 唯一索引允许多个 `NULL` 的特性，同时满足「同一时刻一人仅一有效单」和「取消后允许重购」。

---

## 四、双 MQ 异步交易与事件链路

![双 MQ 异步交易与事件流架构](docs/03-双MQ异步交易与事件链路.png)

> **图 3 说明**：系统按「失败代价与消息语义」拆分双 MQ——RocketMQ 承担必须成功的核心交易命令，Kafka 承担允许最终一致的订单事件扇出，避免统计/风控抖动反压秒杀主链路。

| 场景 | 中间件与 Topic | 消费端与并发 | 一致性与容错设计 |
|---|---|---|---|
| **① 下单削峰** | RocketMQ 普通消息<br>`seckill-order-topic` | `OrderMqConsumer`<br>（`GID_seckill_order`，2–4 线程） | 入口同步发 MQ 等待 Broker ACK，失败当场 `rollbackRedis` + 释放幂等键；消费端按 `uk_ticket` 幂等跳过重复投递，异常返 `RECONSUME_LATER`（重试 16 次进 DLQ） |
| **② 延迟关单** | RocketMQ 延迟消息<br>`seckill-order-delay-topic` | `OrderDelayConsumer`<br>（`delay-level=2`，演示 5s / 生产改 16=30m） | 到期回表查询最新状态，仅对 `status = 0` 执行条件更新 `WHERE status = 0` 关单，随后回滚 MySQL/Redis 库存并按 `request_id` 精确释放幂等键 |
| **③ 支付积分** | RocketMQ 事务消息<br>`seckill-order-paid-topic` | `PayTransactionListener`<br>`PointsConsumer` | Half 半消息 + 本地事务（`markPaid` 条件更新）+ Broker 回查 DB 状态；积分消费端按 `seckill:points:done:{orderNo}` `SETNX` 去重，保证重投不重复加分 |
| **④ 统计风控** | Kafka 事件流<br>`seckill-order-created` | `OrderEventConsumer`<br>`g-stats` / `g-risk` 双消费组 | 广播 `CREATED / PAID / CANCELED` 事件，发送失败仅告警不阻断交易；两组均按 `(type, orderNo)` `SETNX` 去重；`g-risk` 10 秒窗口 > 3 单标记 `SUSPECT`，由 `GET /api/points/{userId}` 暴露 |

---

## 五、本机实测压测与工程复盘

![v1至v4本机压测性能演进与一致性实测对比](docs/04-v1至v4本机压测与对账对比.png)

> **图 4 说明**：左图展示四代版本在相同压测参数下的接单 QPS 与延迟分布（Avg / P99 / Max），右图展示账务核对结果、v4 延迟关单回滚全过程及限流/幂等/单测实测结论。

### 5.1 压测环境与完整数据

- **环境**：Windows 11 / JDK 21.0.8 / Maven 3.9.11 / AMD Ryzen 7 5800H (8C16T) / 16GB RAM / MySQL 8.0 / Redis / RocketMQ 5.x / Kafka (KRaft)
- **客户端**：`stress/stress.py`（每线程复用 HTTP Keep-Alive 长连接，避免将本地 TCP 建连开销计入服务端耗时）
- **压测参数**：**3000 请求 / 200 并发 / 1000 初始库存**（`userId` 为 `1..3000` 互不重复，每次压测前自动重置活动库存与订单）

| 版本 | 说明 | 成功单 / 凭证 | 压测后库存 | 超卖 | QPS | Avg | P95 | P99 | Max | 后台落库 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| **v1** | 无并发保护基线 | 2999 `*` | DB 938 | **+1999** | 741 | 259.3ms | 473.9ms | 575.3ms | 818.1ms | 同步 |
| **v2** | Redis Lua + MySQL 事务同步落库 | 1000 | DB 0 / Redis 0 | **0** | 727 | 266.2ms | 440.9ms | 545.1ms | 916.3ms | 同步 |
| **v3** | Redis 队列异步削峰（接单阶段） | 1000 | DB 0 / Redis 0 | **0** | **835** | **229.4ms** | **257.8ms** | **269.7ms** | **271.7ms** | 0.28s |
| **v4** | RocketMQ 异步削峰（接单阶段） | 凭证 1096 `**` | 63 → 1000 | **0** | 465 | 413.6ms | 542.8ms | 556.7ms | 564.1ms | 0.50s |

> `*` **v1 细节**：`2999 + 938 = 3937`，超卖 `1999` 单；另 1 笔返回 `4004`，实查为高并发下 `genOrderNo()`（毫秒时间戳 + 4 位随机数）碰撞命中 `uk_order_no` 唯一索引。  
> `**` **v4 细节**：接单返回 `0`（拿到凭证）`1096` 笔、`4001`（已售罄）`1904` 笔；后台落库 `SUCCESS 1096`、耗时 `0.50s`。压测脚本末尾打印的 `队列剩余 / 消费者已处理` 取自 v3 的 Redis 队列计数器（`/api/admin/health`），v4 走 RocketMQ 不经该队列，显示 `0` 属指标口径差异而非消费者未工作。

### 5.2 四条核心压测复盘

1. **防超卖闭环成立**：v2 与 v3 均精确成交 `1000` 单、拦截 `2000` 笔 `4001`，MySQL 与 Redis 剩余库存归零，超卖从 `+1999` 降至 `0`。
2. **异步削峰显著压平长尾**：v3 将数据库事务从 HTTP 线程剥离后，相对 v2 吞吐提升 **+14.9%**（`727 → 835`），P99 降低 **-50.5%**（`545.1ms → 269.7ms`），最大耗时压缩 **-70.3%**（`916.3ms → 271.7ms`），后台 4 线程 `0.28s` 消化全部 `1000` 单且零失败。
3. **v4 单机吞吐低于 v3 的真实取舍**：同为「Redis 扣减 + 队列削峰」，v4 接单 QPS 由 `835` 降至 `465`（**-44.3%**），P99 由 `269.7ms` 升至 `556.7ms`（**+106.4%**）。两者的 Redis 交互次数相当，核心差距在于 `RocketMqProducer.sendOrder()` 使用**同步阻塞 `producer.send(msg)`** 等待 Broker ACK（且本机同时运行应用、MySQL、Redis、RocketMQ 与 Kafka 存在单机资源争抢），而 v3 仅执行本地 Redis `LPUSH`。保留同步发送是为了在发送失败时能**当场回滚 Redis 库存并释放幂等键**（见 `MqOrderService.submit` 的 `if (!sent)` 分支），以单机接单延迟换取消息持久化、失败确定性与重试/死信能力。
4. **v4 延迟关单全链路与瞬态窗口观察**：
   - 本轮 v4 接单耗时 `6.45s`，大于演示关单窗口 `delay-level=2`（5s）；前 `1.45s` 创建的未支付订单在压测尚未结束时即触发自动关单，回滚的 `96` 件库存被后续请求合法购得，因此最终合法成交 `1096` 笔凭证（全部落库 `SUCCESS`）。
   - 压测结束瞬间快照显示 `dbStock=63, orderCount=936, redisStock=63`（`936 + 63 = 999`，较 `1000` 差 `1`）；随后全部订单到期关单完成，补跑 `python stress.py reconcile` 复核结果为 `totalStock=1000, dbStock=1000, orderCount=0, redisStock=1000, redisUserCount=0, dbUserCount=0, balanced=True`。
   - **根因定位**：`MqOrderService.handleDelayCancel()` 中 `orderDao.cancel()` 与 `activityDao.restoreStock()` 为两次独立数据库更新，压测末尾的 `stat` 查询恰好命中了「订单已改 `status=2`、库存尚在加回」的在途窗口。这验证了延迟关单在高并发下最终能四方归零，也暴露了关单两步写库应纳入同一事务以消除瞬态读写不一致的改进点（已记入第八节）。

### 5.3 功能校验实测结果

- **限流（`python stress.py ratelimit 30`）**：`userId=1` 连发 30 次（令牌桶容量 `10`、每秒补 `5`），实测 `0 成功` 1 次、`4003 超过限购` 9 次、`4009 被限流` 20 次，限流与限购分层生效。
- **幂等（`python stress.py idem`）**：同 `requestId` 连发 2 次均返回同一订单号 `SK17985142696917987`；第 3 次不带 `requestId` 被 Redis 已购记录拦截（`4003`）；库存 `1000 → 999`、订单 `0 → 1`。
- **对账（`python stress.py reconcile`）**：幂等校验后实测 `totalStock=1000, dbStock=999, orderCount=1, redisStock=999, redisUserCount=1, dbUserCount=1, balanced=True`。

---

## 六、代码审查与可靠性缺陷修复记录

在项目重构与压测排错过程中，系统排查并修复了以下 8 类高并发与工程可靠性隐患（均已通过单元测试或本机复现验证）：

| # | 发现的问题 / 隐患 | 根因分析 | 修复方案 | 验证方式 |
|---|---|---|---|---|
| 1 | 对账修复后 `seckill.lua` 报错崩坏 | 早期 `ReconcileService` 回填非数值字符串 `"REPAIRED"`，导致 Lua `tonumber()` 返回 `nil` | 改为查询 MySQL 有效单真实计数写入整数字符串，并支持检测/清除非数值脏条目 | `ReconcileServiceTest` + `redis-cli --eval` 复现与回归 |
| 2 | 关单后用户无法重购且对账失衡 | 原 `(user_id, activity_id)` 唯一索引未区分已取消状态，统计亦计入已取消单 | 引入 MySQL 8 生成列 `active_flag = IF(status=2, NULL, 1)` + `uk_user_activity_active`，对账仅计 `status IN (0,1)` | `sql/init.sql` + v4 全量关单后 `reconcile` 归零 |
| 3 | 同类调用事务失效 & MQ 重投误回滚 | 同类自调用绕过 `@Transactional`；MQ 重复消费撞唯一索引时误调用 `rollbackRedis` 与 `restoreStock` | `persistOrder` 改用 `TransactionTemplate`；新增 `uk_ticket` 唯一索引，重复 `ticket` 直接幂等返回原单号不回滚 | `SeckillServiceTest`（并发重复 ticket 与冲突回滚用例） |
| 4 | Lua 脚本错误被静默伪装为 Redis 降级 | `tryDeductInRedis` 宽泛捕获 `DataAccessException` 返回降级码，吞掉脚本异常 | 优先捕获 `RedisSystemException` 记 ERROR 抛 `5000`，仅连接异常触发降级 | `SeckillServiceTest` 异常分流用例 |
| 5 | Redis 补偿非原子、造幽灵库存与残留 `"0"` | Java 端分步 `INCR` / `HINCRBY` 存在并发窗口，缺失 key 时会凭空创建库存，归零残留 `"0"` | 新增 `lua/rollback.lua`：仅在库存 key 存在时加回，已购计数 `<= 0` 自动 `HDEL` | `redis-cli --eval` 三种边界实测 |
| 6 | 关单删幂等键使用 `KEYS` 阻塞且误删 | `IdempotentService.clear` 使用 `KEYS seckill:idem:{uid}:*`，单线程阻塞且清掉同用户其他活动键 | 订单表落盘 `request_id`，关单时按 `(userId, requestId)` 精确 `DEL` | `IdempotentServiceTest` |
| 7 | v4 缺 IP 限流 & Kafka 重复消费重复计数 | v4 入口遗漏 IP 维度令牌桶；Kafka `g-stats` / `g-risk` 无消费端去重；`setKeys()` 注释误称控制顺序 | v4 补齐双限流；Kafka 两组增加 `(type, orderNo)` `SETNX` 去重；修正注释 | `MqOrderServiceTest` + `OrderEventConsumerTest` |
| 8 | Win11 24H2+ Kafka 静默退出 & 压测误报 | `start-mq.bat` 引号嵌套致 `KAFKA_HEAP_OPTS` 为空回退 `wmic`（Win11 已移除）；`stress.py` 未探活误报重置 | 修正批处理环境变量、补端口占位与 9093 清理；`stress.py` 增加 `preflight()` 探活与 `require_data()` 校验 | 本机完整拉起 RocketMQ/Kafka 并跑通 v4 压测 |

---

## 七、自动化验证与快速启动

### 7.1 单元测试与 Lua 实测

- **Maven 单元测试**：`mvn test` 共 **16 项 JUnit 5 + Mockito 用例全部通过**，覆盖：
  - `SeckillServiceTest`（重复 ticket 幂等、并发冲突回滚不污染 Redis、DB 售罄原子回滚、脚本异常与连接降级分流）
  - `ReconcileServiceTest`（计数漂移修复、非数值脏值检测与整数重建）
  - `MqOrderServiceTest`（IP 限流、处理中 `4010`、重复消费跳过、延迟关单并发保护）
  - `OrderEventConsumerTest`（`g-stats` / `g-risk` 双消费组去重）
  - `IdempotentServiceTest`（三态流转与精确释放）
- **Redis Lua 真机校验**：通过本机 `redis-server.exe` + `redis-cli --eval` 逐项验证 `seckill.lua`（`-1 / 0 / 2 / 1` 及数值回填）、`rollback.lua`（存在加回、归零 `HDEL`、缺失不重建）与 `rate_limit.lua`（令牌放行与限流）。

### 7.2 快速启动步骤

**环境要求**：JDK 17+（已用 JDK 21 验证）、Maven 3.9+、MySQL 8.0+、Redis 6/7；可选 RocketMQ 5.x、Kafka（KRaft）。

1. **启动 MySQL 与 Redis**：Linux/Docker 可参考根目录 `docker-compose.yml`；Windows 本地可直接运行 `start-redis.bat` 并启动本机 MySQL 8 服务。
2. **初始化数据库**：
   ```bash
   mysql -uroot -p --default-character-set=utf8mb4 < sql/init.sql
   ```
3. **核对配置**：检查 `src/main/resources/application.yml` 中的数据库连接密码及 `seckill.mq.enabled` / `seckill.kafka.enabled` 开关（无 MQ 时可关闭，不影响 v1–v3）。
4. **启动 MQ（可选，用于 v4 / 支付 / 统计）**：按本机路径核对 `start-mq.bat` / `start-kafka.bat` 中的 `JAVA_HOME`、`ROCKETMQ_HOME`、`KAFKA_HOME`，启动后监听 `9876 / 10911 / 9092`。
5. **运行测试并启动应用**：
   ```bash
   mvn test
   mvn spring-boot:run
   curl http://127.0.0.1:8080/api/admin/health
   ```

### 7.3 压测与功能校验命令

`stress/stress.py` 仅依赖 Python 标准库（Windows 可配合 `run-stress.bat`），运行前自动执行 `/api/admin/health` 探活，压测模式自动重置 `activityId=1`（1000 库存）并在结束后输出三方核对：

```bash
# 压测模式：python stress/stress.py <v1|v2|v3|v4> [总请求=3000] [并发=200]
python stress/stress.py v1 3000 200
python stress/stress.py v2 3000 200
python stress/stress.py v3 3000 200
python stress/stress.py v4 3000 200

# 功能校验模式
python stress/stress.py ratelimit 30   # 单用户 30 连发，验证 4009 限流与 4003 限购分层
python stress/stress.py idem           # 同 requestId 重复提交，验证订单号幂等与库存仅扣 1
python stress/stress.py reconcile      # 只读三方对账（修复需调 GET /api/admin/reconcile/1?fix=true）
```

<details>
<summary>展开查看：压测脚本细节与常见返回码说明</summary>

- **userId 分配**：`v1–v4` 按 `1..总请求` 递增分配不同用户，避免压测被单用户限购误拦截；`ratelimit` 固定 `userId=1`（需大于桶容量 10 才会出现 `4009`）；`idem` 使用 `userId=9999`。
- **两段式统计（v3 / v4）**：第一段仅统计用户拿到 `ticket` 的接单耗时，第二段并发轮询 `GET /api/seckill/result/{ticket}` 直到退出 `PENDING`，独立统计后台落库耗时。
- **常见返回码**：
  - `0` 成功 ｜ `4001` 已售罄 ｜ `4002` 未预热 ｜ `4003` 超过限购 ｜ `4004` 重复下单（含 `uk_order_no` 碰撞）
  - `4005` 订单不存在/已取消 ｜ `4006` 活动/订单不存在 ｜ `4007` 不在活动时间 ｜ `4008` 凭证不存在
  - `4009` 被限流 ｜ `4010` 幂等处理中 ｜ `5000` 服务端/Lua 脚本错误 ｜ `5001` Redis 通道不可用 ｜ `5002` MQ 未连接/发送失败

</details>

---

## 八、核心接口与已知边界

### 8.1 核心 API 一览

| 方法 | 路径 | 说明 |
|---|---|---|
| `GET` | `/api/activity/list`、`/api/activity/{id}` | 活动列表与详情（Redis 缓存，异常直查 DB） |
| `POST` | `/api/admin/preheat/{id}`、`/api/admin/reset/{id}` | 库存预热 / 重置活动数据供重复压测 |
| `GET` | `/api/admin/health` | Redis 状态、降级标记与 v3 队列深度 |
| `GET` | `/api/admin/reconcile/{id}?fix=false` | 三方对账；`fix=true` 按 MySQL 真实有效单修复 Redis |
| `POST` | `/api/seckill/v1~v4/{id}?userId=&requestId=` | 四代秒杀下单接口（v1 漏洞基线 / v2 同步 / v3 List / v4 RocketMQ） |
| `GET` | `/api/seckill/result/{ticket}` | 异步下单结果轮询 |
| `POST` | `/api/order/pay/{orderNo}` | 模拟支付（触发 RocketMQ 事务消息加积分与 Kafka `PAID` 事件） |
| `GET` | `/api/order/{orderNo}`、`/api/points/{userId}` | 查询订单详情 / 查询积分与风控 `suspicious` 标记 |
| `GET` | `/api/admin/stats` | Kafka `g-stats` 实时订单数、支付/取消数与 GMV |

### 8.2 已知边界与待演进项

- **鉴权与支付简化**：演示环境由参数传入 `userId`，未接入 JWT/登录态鉴权；支付接口为模拟回调。
- **延迟关单瞬态事务窗口**：`MqOrderService.handleDelayCancel()` 当前顺序执行 `orderDao.cancel()` 与 `activityDao.restoreStock()`，v4 高并发压测实测已观测到 1 笔在途读取窗口（全部关单后账平）；后续可将两步库操作纳入 `TransactionTemplate` 消除瞬态读差。
- **订单号生成策略**：当前 `genOrderNo()` 采用毫秒时间戳 + 4 位随机数，在 v1 高并发实测中出现过 1/3000 碰撞；生产需替换为雪花算法（Snowflake）或分段发号器。
- **单机部署边界**：单实例部署，未引入分布式集群限流、多 Broker 主从高可用与死信队列告警平台；v3 Redis List 仅作轻量对比方案，重试与死信由 v4 RocketMQ 承担。
- **Docker 模板说明**：根目录 `docker-compose.yml` 仅作为 MySQL 8 + Redis 7 标准模板提供，本机未安装 Docker 尚未实测。
