# 秒杀库存系统 · 五道防线 + 四个 MQ 场景

> Spring Boot 3 + MySQL 8 + Redis + RocketMQ + Kafka，约 3300 行代码。
> 围绕「一个下单接口」做的并发与一致性方案：超卖 → 限流 → 幂等 → 削峰 → 降级对账，
> 再用 RocketMQ 和 Kafka 落四个异步场景。所有结论都有本机压测数据支撑。

## 架构

![架构图](docs/03-架构图.png)

请求自上而下经过五层，每层只解决一个问题：

| 层 | 解决的问题 | 实现 |
|---|---|---|
| ① 限流 | 单用户高频请求 | `RateLimitService` + `lua/rate_limit.lua`（用户桶 + IP 桶） |
| ② 幂等 | 同一请求重复提交 | `IdempotentService`（requestId 占坑） |
| ③ 扣减 | 并发下库存超卖 | `SeckillService` + `lua/seckill.lua` 原子扣减 |
| ④ 落库 | 数据库被高并发打穿 | v2 同步落库 / v3 Redis 队列 / v4 RocketMQ 削峰 |
| ⑤ 兜底 | Redis 宕机、数据不一致 | 降级走纯 MySQL + `ReconcileService` 三方对账 |

细节见 `docs/01-请求链路图.png`（v1/v2 请求链路对比）和 `docs/02-超卖原因.png`（超卖时序）。

![消息队列四场景](docs/04-消息队列四场景.png)

## 核心设计

### 1. 库存不超卖

- **v1 的问题**：查库存 → 判断 → 写回，四步之间没有保护。两个线程同时读到 1000，各自写回 999，后写覆盖先写，库存只减 1 却卖出 2 单。压测 3000 请求打 1000 库存，v1 卖出 3000 单。
- **v2 的解法**：`seckill.lua` 把「判库存 + 扣减 + 记录已购」放进一个 Lua 脚本，Redis 单线程执行，中间插不进任何命令。返回值：`0` 成功 / `1` 售罄 / `2` 超限购 / `-1` 未预热 / `-2` Redis 不可用。
- **兜底**：Redis 扣减成功后，数据库用 `UPDATE ... SET available_stock = available_stock - 1 WHERE available_stock >= 1` 条件更新；订单表 `uk_user_activity` 唯一索引拦住重复下单，撞索引则回滚 Redis 扣减。
- 同样的 3000 请求，v2 正好卖出 1000 单，超卖 0。

### 2. 限流与幂等

- **限流**：Redis Lua 实现令牌桶（用户容量 10、每秒补 5；IP 桶 3000/秒），被拦返回 4009。Redis 不可用时 fail-open 全放行，避免「Redis 一挂全站下不了单」。
- **幂等**：前端带 `requestId`，后端 `SETNX` 占坑，区分首次 / 处理中 / 已完成三种状态；重放直接返回上一次的结果。即使 requestId 不同，Lua 里的已购记录和数据库唯一索引仍能拦住同一用户重复下单。

### 3. 降级与对账

- **降级**：Redis 不可用时，`tryDeductInRedis` 返回 `-2`，请求自动改走纯 MySQL 条件更新 —— 吞吐下降但不超卖、不丢单；`/api/admin/health` 返回 `degraded=true`。
- **对账**：`ReconcileService` 以 MySQL 为准做三项校验 —— 库存账平不平、Redis 库存与 MySQL 是否一致、Redis 已购名单与订单表是否对得上。`fix=true` 时按 MySQL 重建 Redis 库存 key、回填已购名单。

### 4. 四个 MQ 场景

| 场景 | 机制 | 要点 |
|---|---|---|
| 削峰 | RocketMQ 普通消息 | 扣减成功即返回 ticket，不等落库；`OrderMqConsumer` 异步建单 |
| 延迟取消 | RocketMQ 延迟消息 | 5 秒后回查订单状态，仍待支付则取消并回滚库存；不信任消息体 |
| 支付积分 | RocketMQ 事务消息 | 半消息 + 本地事务（`UPDATE ... WHERE status=0`）+ 回查，保证支付与积分最终一致 |
| 统计风控 | Kafka 消费组 | `g-stats` 更新订单/支付/取消/GMV，`g-risk` 做 10 秒窗口频次风控；两个消费组互不影响 |

**为什么用两个 MQ**：RocketMQ 扛「业务命令」（可靠投递、延迟消息、事务消息，丢了就是事故）；Kafka 扛「事件流」（高吞吐、多消费组、可回放，下游可随意增加）。选型看的是失败代价由谁承担，不是哪个更强。

**消息可靠性**：发送失败则回滚 Redis 扣减并返回 5002；消费失败 `RECONSUME_LATER` 重试 16 次后进死信队列；消费端全部幂等（唯一索引 / SETNX / `WHERE status=0`）—— MQ 只保证至少一次，正好一次要自己实现。

## 压测数据

同一台机器、3000 请求 / 200 并发 / 1000 库存、长连接客户端：

| 版本 | 说明 | 成功订单 | 超卖 | QPS | P99 |
|---|---|---|---|---|---|
| v1 | 无并发保护 | 3000 | +2000 | 792 | 749ms |
| v2 | Redis Lua + 同步落库 | 1000 | 0 | 862 | 645ms |
| v3 | v2 + 队列削峰（只算接单） | 1000 | 0 | 916 | 312ms |

- v1 的超卖量每次不同但恒大于 1000；v2/v3 每次正好 1000。
- v3 的 QPS 只比 v2 高 6%，P99 从 645ms 降到 312ms —— 削峰削的是长尾。
- 压测前先压空接口标定客户端上限：短连接 1465 QPS、长连接 2892 QPS，否则测到的是建连开销。
- v4（RocketMQ）做了功能验证（削峰、延迟关单、支付积分、统计均跑通），未重新压测；上表的 312ms 来自 v3。

## 快速启动

**环境**：JDK 17+、Maven、MySQL 8、Redis。可选：RocketMQ 5.x、Kafka（不装也能跑 v1~v3）。

1. 启动 Redis（`tools/` 放绿色版后双击 `start-redis.bat`，或直接用本机 Redis）。
2. 启动 MySQL，然后 `mysql -uroot -p --default-character-set=utf8mb4 -e "source sql/init.sql"`。
3. 改 `src/main/resources/application.yml` 里的数据库密码。
4. `mvn spring-boot:run`，访问 <http://127.0.0.1:8080/api/admin/health> 确认 `redis=UP`。
5. 需要 MQ 场景时：改好 `start-mq.bat` 顶部的 `JAVA_HOME` / `ROCKETMQ_HOME` / `KAFKA_HOME` 后双击，等三个端口（9876/10911/9092）监听即可；`seckill.mq.enabled=false` 可关闭 MQ。

压测：`python stress/stress.py v1 3000 200`（支持 `v1 / v2 / v3 / ratelimit / idem`）。

## 接口

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/api/activity/list`、`/api/activity/{id}` | 活动列表与详情 |
| POST | `/api/admin/preheat/{id}` | 预热：MySQL 库存 → Redis |
| POST | `/api/admin/reset/{id}` | 重置活动 |
| GET | `/api/admin/health` | 健康检查：Redis 状态 / 是否降级 / 队列积压 |
| GET | `/api/admin/reconcile/{id}?fix=` | 三方对账，`fix=true` 自动修复 |
| POST | `/api/seckill/v1/{id}?userId=` | 有漏洞的版本（复现超卖） |
| POST | `/api/seckill/v2/{id}?userId=&requestId=` | Lua + 同步落库 |
| POST | `/api/seckill/v3/{id}?userId=&requestId=` | Redis 队列异步下单，返回 ticket |
| POST | `/api/seckill/v4/{id}?userId=&requestId=` | RocketMQ 削峰下单，返回 ticket |
| GET | `/api/seckill/result/{ticket}` | 异步下单结果 |
| POST | `/api/order/pay/{orderNo}` | 支付（事务消息入口） |
| GET | `/api/order/{orderNo}`、`/api/points/{userId}` | 查订单 / 查积分与风控标记 |
| GET | `/api/admin/stats` | Kafka 消费组统计的订单数 / 支付数 / 取消数 / GMV |

返回码：`0` 成功、`4001` 已售罄、`4002` 未预热、`4003` 超过限购、`4004` 重复下单、`4006` 不存在、`4007` 不在活动时间、`4009` 被限流、`4010` 处理中、`5001` 异步通道不可用、`5002` 消息发送失败。

## 已知限制

- 无登录鉴权，`userId` 直接走 URL 参数。
- 支付是模拟回调，未对接真实支付渠道。
- 单机单实例，未做集群部署、分布式锁与集群限流。
- MQ 单 broker、单分区，未涉及顺序消息；事务消息只覆盖「支付 → 积分」一条链路。
- 风控仅做 10 秒窗口计数，未做设备指纹等。
- `OrderQueueConsumer`（v3 Redis 队列）失败只记 FAILED、不重试；重试与死信由 v4 的 RocketMQ 承担。
- 没有商品、购物车、优惠券等外围模块 —— 这是库存扣减与消息链路的最小闭环。
