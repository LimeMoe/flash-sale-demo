# Flash-Sale 并发秒杀交易系统

基于 **Spring Boot 3 + MySQL 8 + Redis (Lua) + RocketMQ + Kafka** 的秒杀下单与异步交易链路实现，聚焦高并发库存防超卖、请求限流与幂等、削峰解耦、延迟关单、事务消息最终一致、异常降级与三方对账。

## 系统架构

![架构图](docs/03-架构图.png)

请求自上而下经过五层防线：

| 层 | 解决的问题 | 关键实现 |
|---|---|---|
| ① 限流 | 单用户/单 IP 突发刷接口 | `RateLimitService` + `lua/rate_limit.lua`（Redis 分布式令牌桶，v2/v3/v4 均覆盖用户级与 IP 级；Redis 不可用时 fail-open） |
| ② 幂等 | 超时重试、重复提交 | `IdempotentService`（`SETNX` 区分首次 / 处理中 / 已完成；订单表保存 `request_id` 供取消后精确释放） |
| ③ 扣减 | 并发超卖与超限购 | `SeckillService` + `lua/seckill.lua`（Redis 单线程原子脚本；MySQL 条件更新与生成列唯一索引兜底） |
| ④ 落库 | 数据库高并发写压力 | v2 同步事务落库 / v3 Redis List 异步削峰 / v4 RocketMQ 削峰（`TransactionTemplate` 保障扣库存与建单事务原子性） |
| ⑤ 兜底 | Redis 宕机、数据漂移 | Redis 连接中断自动降级纯 MySQL 条件更新；`lua/rollback.lua` 原子回滚；`ReconcileService` 三方对账与数值型修复 |

请求链路与超卖时序见 [docs/01-请求链路图.png](docs/01-请求链路图.png) 与 [docs/02-超卖原因.png](docs/02-超卖原因.png)。

![消息队列四场景](docs/04-消息队列四场景.png)

## 消息队列四个异步场景

| 场景 | 组件与机制 | 关键设计 |
|---|---|---|
| 下单削峰 | RocketMQ 普通消息 | Redis 预扣后立即返回 `ticket`，`OrderMqConsumer` 异步落库；失败 `RECONSUME_LATER` 重试后进死信队列；消费端按 `ticket` 唯一键实现幂等 |
| 延迟关单 | RocketMQ 延迟消息 | 到期回表查询最新状态，仅对 `status = 0`（待支付）执行条件更新关单（`WHERE status = 0`），并原子回滚 MySQL/Redis 库存与精确释放幂等键 |
| 支付积分 | RocketMQ 事务消息 | 半消息 + 本地事务（`markPaid` 条件更新）+ Broker 回查，消费端按订单号 `SETNX` 去重 |
| 统计风控 | Kafka 双消费组 | `g-stats` 累加订单/支付/取消与 GMV，`g-risk` 做 10 秒窗口频次风控；两组均按 `(type, orderNo)` 通过 Redis `SETNX` 去重，发送异常不阻断主链路 |

**双 MQ 分工**：RocketMQ 承载核心交易命令（削峰、延迟关单、事务消息）；Kafka 承载非强一致订单事件流（多消费组解耦、可扩展下游订阅方）。

## 核心设计细节与可靠性修复

- **取消后重新下单与对账一致**：`t_seckill_order` 引入 MySQL 8 生成列 `active_flag = IF(status = 2, NULL, 1)`，配合 `UNIQUE KEY uk_user_activity_active (user_id, activity_id, active_flag)`；统计与对账仅计入有效单（`status IN (0, 1)`），保证关单回滚库存后 `dbStock + activeOrderCount == totalStock` 成立，且用户可重新参与活动。
- **对账数值型回填**：`ReconcileService` 以 MySQL 有效订单真实购买计数重建 Redis `seckill:user:{activityId}` 哈希（整数字符串），修复早期写入非数值字符串 `"REPAIRED"` 导致 `seckill.lua` 中 `tonumber()` 返回 `nil` 报错的问题；同时支持检测并修复异常/非数值脏条目。
- **事务性与 MQ 重复投递保护**：`SeckillService.persistOrder` 使用 `TransactionTemplate` 确保扣库存与建单在同一数据库事务内（规避同类内部调用绕过 `@Transactional`）；订单表增加 `ticket` 唯一索引，重复投递时直接幂等返回原订单号，**不误回滚 Redis 库存、不误加回 DB 库存**。
- **区分脚本错误与连接降级**：`tryDeductInRedis` 单独捕获 `RedisSystemException` 记录 ERROR 并返回 `5000`，避免 Lua 脚本错误被静默吞掉伪装成 Redis 宕机降级。
- **原子回滚脚本**：新增 `lua/rollback.lua`，库存 key 不存在时不误造幽灵库存；用户已购计数归零时执行 `HDEL` 清理 hash field，避免残留 `"0"` 干扰对账。
- **无阻塞精确幂等清理**：取消订单时按订单表保存的 `request_id` 精确删除 `seckill:idem:{userId}:{requestId}`，移除阻塞式 `KEYS` 扫描及误删其他活动键的问题。
- **v4 限流与 Kafka 幂等对齐**：v4 补齐与 v2/v3 一致的用户级 + IP 级双重限流；Kafka `g-stats` / `g-risk` 消费组均增加 `(type, orderNo)` 去重；修正 `RocketMqProducer` 中关于 `msg.setKeys()` 仅作索引而非队列路由的注释说明。

## 已执行验证

- **单元测试（Maven + JUnit 5 + Mockito）**：16 项测试全部通过（`mvn test`），覆盖 `SeckillService`（重复 ticket 幂等、并发冲突回滚且不污染 Redis、DB 售罄原子回滚、脚本异常与连接降级区分）、`ReconcileService`（脏值/计数不一致修复与数值回填）、`MqOrderService`（IP 限流、处理中冲突、重复消费跳过、延迟关单并发保护）、`OrderEventConsumer`（双消费组事件去重）和 `IdempotentService`（状态机与精确清理）。
- **Redis Lua 脚本实测**：已通过本机 `redis-server.exe` + `redis-cli --eval` 验证 `seckill.lua`（未预热 `-1` / 首次 `0` / 重复 `2` / 售罄 `1` / 数值回填 `2`）、`rollback.lua`（库存恢复、计数归零删除 field、缺失库存不重建）和 `rate_limit.lua`（令牌桶放行与限流）。

## 本机实测压测与功能校验

测试环境：`Windows 11 / JDK 21 / Maven 3.9.11 / AMD Ryzen 7 5800H (8C16T) / 16GB RAM / MySQL 8.0 / Redis`；脚本：`stress/stress.py`（HTTP Keep-Alive 长连接，避免将 TCP 建连开销误计入服务端耗时），压测参数：**3000 请求 / 200 并发 / 1000 初始库存**。

| 版本 | 说明 | 成功订单 | 超卖 | QPS | 平均 | P95 | P99 | 最大 | 后台落库 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| v1 | 无并发保护基线 | 2999* | +1999 | 741 | 259.3ms | 473.9ms | 575.3ms | 818.1ms | 同步 |
| v2 | Redis Lua + MySQL 事务同步落库 | 1000 | 0 | 727 | 266.2ms | 440.9ms | 545.1ms | 916.3ms | 同步 |
| v3 | Redis 队列异步削峰（接单阶段） | 1000 | 0 | 835 | 229.4ms | 257.8ms | 269.7ms | 271.7ms | 0.28s |
| v4 | RocketMQ 异步削峰（接单阶段） | 936（凭证 1096）** | 0 | 465 | 413.6ms | 542.8ms | 556.7ms | 564.1ms | 0.50s |

> `*` v1 压测后 MySQL 剩余库存 `938`、累计订单 `2999`（`2999 + 938 = 3937`，超卖 `1999` 单）；另 1 笔返回 `4004`（高并发下毫秒时间戳 + 4 位随机数订单号碰撞命中 `uk_order_no` 唯一索引）。  
> `**` v4 本轮 RocketMQ Broker 在线。接单阶段返回 `0`（拿到凭证）`1096` 笔、`4001`（已售罄）`1904` 笔；后台落库 `SUCCESS 1096`、耗时 `0.50s`。压测后 MySQL 库存 `63`、累计订单 `936`、Redis 库存 `63`，即 `936 + 63 = 999`，与初始库存 `1000` 相差 `1`（未超卖）。凭证数与落库订单数相差的 `160` 笔，为压测期间延迟关单到期回滚库存所致。`队列剩余 / 消费者已处理` 取自 v3 的 Redis 队列计数器，v4 走 RocketMQ 不经过该队列，故显示 `0`，不代表消费者未工作。压测结束后补跑 `reconcile` 复核：`totalStock=1000, dbStock=1000, orderCount=0, redisStock=1000, balanced=True, problems=[]`——全部订单延迟关单完成后库存精确回到 `1000`，说明收尾时的 `1` 笔差额是回滚在途的瞬时状态，未发生库存泄漏。

**关键结论**：
- **防超卖闭环有效**：v2 与 v3 均精确成交 `1000` 单、返回 `2000` 笔 `4001`（已售罄），MySQL 与 Redis 剩余库存均为 `0`，超卖为 `0`。
- **削峰显著压低长尾延迟**：v3 接单阶段相比 v2 同步落库，QPS 由 `727` 提升至 `835`（**+14.9%**），P99 由 `545.1ms` 降至 `269.7ms`（**-50.5%**），最大耗时由 `916.3ms` 降至 `271.7ms`；后台 4 线程 `0.28s` 完成全部 `1000` 笔订单落库（`0` 失败）。
- **延迟关单回滚链路完整**：v4 压测产生的 `1096` 笔订单全部到期关单后复核 `reconcile`，得到 `dbStock=1000, orderCount=0, redisStock=1000, redisUserCount=0, dbUserCount=0, balanced=True, problems=[]`——MySQL 库存、Redis 库存、订单表与用户已购计数四方精确归零，无脏数据残留；压测收尾时的 `1` 笔差额为回滚在途的瞬时状态，非库存泄漏。
- **v4 接单阶段慢于 v3**：同为「Redis 扣减 + 消息队列削峰」的两段式链路，v4 接单 QPS 由 v3 的 `835` 降至 `465`（**-44.3%**），平均耗时由 `229.4ms` 升至 `413.6ms`（**+80.3%**），P99 由 `269.7ms` 升至 `556.7ms`（**+106.4%**），最大耗时由 `271.7ms` 升至 `564.1ms`（**+107.6%**）。两者 Redis 操作次数相当（各 5 次：用户级与 IP 级限流 2 次、库存扣减 1 次、结果回写与入队/发送 2 次），差距集中在 `RocketMqProducer.sendOrder()` 中的 `producer.send(msg)` 为**同步阻塞发送**，需等待 Broker 返回 ACK 才继续；而 v3 的 `redis.opsForList().leftPush()` 仅为一次本地 Redis 命令。同步发送的收益是返回前即可确认消息已被 Broker 接收，失败时能当场执行 `rollbackRedis` 与幂等键释放（见 `MqOrderService.submit` 的 `if (!sent)` 分支）；代价是接单链路多一次跨进程网络往返，在 200 并发下被放大为整体吞吐下降。

**功能校验结果（实测）**：

- `ratelimit 30`（`userId=1`，桶容量 `10`、每秒补 `5`）：`0 成功` 1 次、`4003 超过限购` 9 次、`4009 被限流` 20 次，限流与限购分层生效。
- `idem`：同 `requestId` 连续提交 2 次均返回同一订单号 `SK17985142696917987`；第 3 次不带 `requestId` 被 Redis 已购记录拦截（`4003`）；库存 `1000 → 999`、订单 `0 → 1`。
- `reconcile`：`totalStock=1000, dbStock=999, orderCount=1, redisStock=999, redisUserCount=1, dbUserCount=1, balanced=True`。

复现命令：

```bash
python stress/stress.py v1 3000 200
python stress/stress.py v2 3000 200
python stress/stress.py v3 3000 200
python stress/stress.py v4 3000 200
python stress/stress.py ratelimit 30
python stress/stress.py idem
python stress/stress.py reconcile
```

### 压测脚本参数说明

`stress/stress.py` 仅依赖 Python 标准库，固定目标 `http://127.0.0.1:8080`、`activityId=1`、初始库存 `1000`。每个工作线程复用一条 HTTP Keep-Alive 长连接，避免把本地 TCP 建连开销计入服务端耗时。

命令格式：`python stress/stress.py <模式> [参数...]`，也可直接双击 `run-stress.bat`（自动切目录并设置 `PYTHONIOENCODING=utf-8`，不带参数时默认跑 `v1 3000 200`）。

#### 压测模式（v1 / v2 / v3 / v4）

| 模式 | 语法 | 总请求（默认） | 并发（默认） | 打到的接口 | 链路 |
|---|---|---:|---:|---|---|
| `v1` | `v1 [总请求] [并发]` | 3000 | 200 | `POST /api/seckill/v1/1?userId=` | 纯 MySQL 无锁扣减（复现超卖） |
| `v2` | `v2 [总请求] [并发]` | 3000 | 200 | `POST /api/seckill/v2/1?userId=` | Redis Lua 预扣 + MySQL 事务同步落库 |
| `v3` | `v3 [总请求] [并发]` | 3000 | 200 | `POST /api/seckill/v3/1?userId=` | Redis 扣减 + Redis List 队列削峰（两段式） |
| `v4` | `v4 [总请求] [并发]` | 3000 | 200 | `POST /api/seckill/v4/1?userId=` | Redis 扣减 + RocketMQ 削峰（两段式） |

- **参数含义**：`总请求` = 发出的 HTTP 请求总数；`并发` = `ThreadPoolExecutor` 的 `max_workers`，即同时在途的请求数。
- **userId 分配**：v1/v2/v3/v4 按 `i + 1` 递增（`1..总请求`），保证每个请求是不同用户，不会被「超过限购」误伤。
- **两段式（v3 / v4）**：第一段只统计用户实际等待的接单耗时；随后轮询 `GET /api/seckill/result/{ticket}` 直到状态不再是 `PENDING`，单独统计后台落库耗时。
- **自动重置**：每个压测模式开始前都会调用 `POST /api/admin/reset/1`，把库存重置为 `1000`、清空订单。
- **压测后自动对账**：跑完会打印「已卖 + 剩余」与初始库存的对比，并给出超卖单数。

自定义参数示例：

```bash
python stress/stress.py v2 10000 500   # 10000 请求 / 500 并发
python stress/stress.py v3 5000 100    # 5000 请求 / 100 并发
```

#### 功能校验模式

| 模式 | 语法 | 参数 | 验证内容 | 依赖 |
|---|---|---|---|---|
| `ratelimit` | `ratelimit [次数]` | 次数默认 `30` | 同一个 `userId=1` 连发 N 次，观察 `4009 被限流` 是否出现 | Redis |
| `idem` | `idem` | 无 | 同一 `requestId` 连发 2 次 + 第 3 次不带 `requestId`，验证只扣一次库存 | Redis + MySQL |
| `reconcile` | `reconcile` | 无 | 三方对账：Redis 库存 / MySQL 库存 / 订单表是否一致 | Redis + MySQL |

- `ratelimit` 走 v2 接口，配令牌桶（容量 `10`、每秒补 `5`，见 `application.yml` 的 `seckill.ratelimit`）。**必须远大于 10 次**才能看到 `4009`，因为前 10 次会把桶里令牌用完。
- `idem` 使用 `userId=9999`，第 1、2 次带同一 `requestId`，第 3 次不带；期望两次返回同一订单号、库存只扣 `1`。
- `reconcile` 只读检查，不修改数据（修复需调 `GET /api/admin/reconcile/{id}?fix=true`）。

#### 常见返回码

| 码 | 含义 | 压测中出现的场景 |
|---|---|---|
| `0` | 成功 | 下单成功 |
| `4001` | 已售罄 | 库存卖光后的正常拒绝 |
| `4003` | 超过限购 | 同一用户重复下单（`idem` 第 3 次） |
| `4004` | 重复下单 | 订单号碰撞命中 `uk_order_no`（v1 出现过 1 次） |
| `4009` | 被限流 | 令牌桶耗尽（`ratelimit` 模式） |
| `5001` | 异步通道不可用 | Redis 异常导致 v3/v4 队列不可用 |
| `5002` | MQ 未连接/发送失败 | RocketMQ Broker 未启动（v4 全部失败时） |

## 快速启动

**环境要求**：JDK 17+（本机已用 JDK 21 验证编译与测试）、Maven 3.9+、MySQL 8.0+、Redis 6/7；可选 RocketMQ 5.x、Kafka（KRaft）。

1. 启动 MySQL 与 Redis（Linux/Docker 可参考根目录 `docker-compose.yml` 一键起 MySQL 8 + Redis 7；Windows 本地可用 `start-redis.bat` 与已安装的 MySQL 服务）。
2. 初始化表结构：`mysql -uroot -p --default-character-set=utf8mb4 < sql/init.sql`。
3. 按本机环境确认 `src/main/resources/application.yml` 中的数据库密码及中间件开关（`seckill.mq.enabled`、`seckill.kafka.enabled`）。
4. 若验证 v4/支付/统计链路：按本机路径检查 `start-mq.bat` 中的 `JAVA_HOME`、`ROCKETMQ_HOME`、`KAFKA_HOME` 并启动（监听 `9876 / 10911 / 9092`）。
5. 启动服务并检查健康接口：

```bash
mvn test
mvn spring-boot:run
curl http://127.0.0.1:8080/api/admin/health
```

## 核心接口

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/api/activity/list`、`/api/activity/{id}` | 活动列表与详情 |
| POST | `/api/admin/preheat/{id}`、`reset/{id}` | 库存预热 / 活动重置 |
| GET | `/api/admin/health` | Redis 状态、降级标记与队列深度 |
| GET | `/api/admin/reconcile/{id}?fix=false` | 三方对账，`fix=true` 按 MySQL 修复 Redis |
| POST | `/api/seckill/v1/{id}?userId=` | 基线漏洞版（复现超卖） |
| POST | `/api/seckill/v2/{id}?userId=&requestId=` | Lua 预扣 + 事务同步落库 |
| POST | `/api/seckill/v3/{id}?userId=&requestId=` | Redis List 异步下单 |
| POST | `/api/seckill/v4/{id}?userId=&requestId=` | RocketMQ 削峰下单 |
| GET | `/api/seckill/result/{ticket}` | 异步下单结果轮询 |
| POST | `/api/order/pay/{orderNo}` | 模拟支付（触发事务消息加积分） |
| GET | `/api/order/{orderNo}`、`/api/points/{userId}` | 查订单 / 查积分与风控标记 |
| GET | `/api/admin/stats` | Kafka `g-stats` 实时统计结果 |

常见返回码：`0` 成功、`4001` 已售罄、`4002` 未预热、`4003` 超过限购、`4004` 重复下单、`4005` 订单不存在、`4006` 活动不存在、`4007` 不在活动时间、`4008` 凭证不存在、`4009` 被限流、`4010` 处理中、`5000` 服务端/脚本错误、`5001` 异步通道不可用、`5002` 消息发送失败。

## 已知边界

- 未接入登录鉴权（`userId` 由参数传入），支付为模拟回调。
- 单机单实例部署，未做集群限流、多 Broker 高可用与死信自动告警平台。
- `IdempotentService` 依赖 Redis TTL（10 分钟），长期防重仍由 MySQL 唯一索引兜底。
- `OrderQueueConsumer`（v3 Redis 队列）仅做基础失败记录；重试与死信队列能力由 v4 RocketMQ 承担。
- `docker-compose.yml` 仅作为 MySQL 8 + Redis 7 标准启动模板提供，尚未在本机 Docker 环境实测（本机未安装 Docker）。
