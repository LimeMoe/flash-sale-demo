package com.example.seckill.service;

import com.example.seckill.dao.ActivityDao;
import com.example.seckill.dao.OrderDao;
import com.example.seckill.entity.Activity;
import com.example.seckill.entity.SeckillOrder;
import com.example.seckill.exception.BizException;
import com.example.seckill.kafka.OrderEvent;
import com.example.seckill.kafka.OrderEventPublisher;
import com.example.seckill.mq.OrderMessage;
import com.example.seckill.mq.OrderPayload;
import com.example.seckill.mq.RocketMqProducer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;

/**
 * 把「下单 / 落库 / 超时取消 / 支付加积分」四条链路串起来的地方。
 *
 * <p>为什么单开一个类而不是塞进 SeckillService：
 * SeckillService 的职责是「保证库存不被超卖」，它不该知道 MQ 的存在。
 * 想换 RabbitMQ、换 Kafka，改的应该是这一个类，而不是核心扣减逻辑 —— 这就是分层的意义。
 */
@Service
public class MqOrderService {

    private static final Logger log = LoggerFactory.getLogger(MqOrderService.class);

    private static final String K_POINTS = "seckill:points:";

    private final SeckillService seckillService;
    private final AsyncOrderService asyncOrderService;
    private final IdempotentService idempotentService;
    private final RateLimitService rateLimitService;
    private final RocketMqProducer producer;
    private final OrderEventPublisher eventPublisher;
    private final ActivityDao activityDao;
    private final OrderDao orderDao;
    private final StringRedisTemplate redis;

    public MqOrderService(SeckillService seckillService,
                          AsyncOrderService asyncOrderService,
                          IdempotentService idempotentService,
                          RateLimitService rateLimitService,
                          RocketMqProducer producer,
                          OrderEventPublisher eventPublisher,
                          ActivityDao activityDao,
                          OrderDao orderDao,
                          StringRedisTemplate redis) {
        this.seckillService = seckillService;
        this.asyncOrderService = asyncOrderService;
        this.idempotentService = idempotentService;
        this.rateLimitService = rateLimitService;
        this.producer = producer;
        this.eventPublisher = eventPublisher;
        this.activityDao = activityDao;
        this.orderDao = orderDao;
        this.redis = redis;
    }

    // ============================================================
    // 一、下单入口（v4）：扣 Redis → 发 MQ → 立刻返回 ticket
    // ============================================================

    public Map<String, Object> submit(long userId, long activityId, String requestId) {
        if (!producer.isReady()) {
            throw new BizException(5002, "RocketMQ 未连接，请改用 /api/seckill/v2 或 /api/seckill/v3");
        }

        // 1. 限流
        if (!rateLimitService.allowUser(userId)) {
            throw new BizException(4009, "请求过于频繁，请稍后再试");
        }

        // 2. 幂等：同一个 requestId 重复提交，直接返回上次的结果
        String prev = idempotentService.tryLock(userId, requestId);
        if (prev != null) {
            if (idempotentService.isPending(prev)) {
                throw new BizException(4010, "上一次请求还在处理中，请用 ticket 查询结果");
            }
            return result("SUCCESS", null, prev, true);
        }

        // 3. Redis 原子扣减（和 v2 完全一样，一行没改）
        Activity activity = seckillService.requireActivity(activityId);
        seckillService.checkTime(activity);
        int code = seckillService.tryDeductInRedis(userId, activity);
        if (code != 0) {
            idempotentService.release(userId, requestId);
            switch (code) {
                case -1 -> throw new BizException(4002, "活动未预热，请先 POST /api/admin/preheat/" + activityId);
                case 1 -> throw new BizException(4001, "已售罄");
                case 2 -> throw new BizException(4003, "超过限购数量");
                default -> throw new BizException(4007, "Redis 不可用，请改用 /api/seckill/v2（会自动降级）");
            }
        }

        // 4. 发消息，不等落库
        String ticket = genTicket();
        asyncOrderService.writeResult(ticket, "PENDING", null, "已提交到 RocketMQ，等待落库");
        boolean sent = producer.sendOrder(new OrderMessage(userId, activityId, ticket, requestId,
                System.currentTimeMillis()));
        if (!sent) {
            // 发不出去必须回滚，否则这台机器上的库存被扣了但永远没人落库 —— 就是「丢单」
            seckillService.rollbackRedis(activityId, userId);
            idempotentService.release(userId, requestId);
            asyncOrderService.writeResult(ticket, "FAILED", null, "消息发送失败");
            throw new BizException(5002, "系统繁忙，请重试");
        }
        return result("PENDING", ticket, null, false);
    }

    // ============================================================
    // 二、消费者要做的事
    // ============================================================

    /**
     * 收到「下单消息」：落库 + 回写结果 + 发延迟消息 + 发 Kafka 事件。
     * <p>
     * 这里把 4 个副作用串在一起，是整套系统最关键的一段：
     * ① 落库（持久化，钱和货的凭证）
     * ② 写回 Redis 结果（让用户的轮询能查到）
     * ③ 发延迟消息（15 秒不付就自动取消）
     * ④ 发 Kafka 事件（统计 / 风控 / 以后的短信，都从这里接）
     */
    public void handleOrderCreated(OrderMessage m) {
        Activity activity = seckillService.requireActivity(m.getActivityId());
        String orderNo;
        try {
            orderNo = seckillService.persistOrder(m.getUserId(), activity);
        } catch (BizException e) {
            // 业务失败（DB 也卖完了 / 一人一单撞唯一索引）：Redis 那边 persistOrder 已经补偿过了，
            // 这里只负责把结果告诉用户，**不要重试** —— 重试一万次结果也一样。
            log.warn("MQ 落库业务失败 user={} activity={} : {}", m.getUserId(), m.getActivityId(), e.getMessage());
            asyncOrderService.writeResult(m.getTicket(), "FAILED", null, e.getMessage());
            return;
        }

        asyncOrderService.writeResult(m.getTicket(), "SUCCESS", orderNo, "抢购成功，请尽快支付");
        idempotentService.finish(m.getUserId(), m.getRequestId(), orderNo);

        // ③ 延迟消息：delayLevel 到了以后来检查这笔付没付
        boolean delayOk = producer.sendDelayCancel(new OrderPayload(orderNo, m.getUserId(), m.getActivityId()));
        if (!delayOk) {
            log.warn("延迟取消消息发送失败 orderNo={}，这笔订单不会被自动取消（需要定时任务兜底）", orderNo);
        }

        // ④ Kafka 事件
        BigDecimal amount = activity.getSeckillPrice();
        eventPublisher.publish(new OrderEvent("CREATED", orderNo, m.getUserId(), m.getActivityId(),
                amount == null ? null : amount.toPlainString(), System.currentTimeMillis()));
    }

    /**
     * 收到「延迟消息」：订单还没支付就取消它。
     * <p>
     * 注意这里用的是 {@code WHERE status = 0} 的条件更新：
     * 如果用户在延迟消息到达前就付了款（status=1），update 影响 0 行，库存不会被错误回滚。
     * 这就是「取消」和「支付」之间的并发安全 —— 靠一条 SQL，不需要分布式锁。
     */
    public void handleDelayCancel(OrderPayload p) {
        SeckillOrder order = orderDao.findByOrderNo(p.getOrderNo());
        if (order == null) {
            return;
        }
        if (order.getStatus() != 0) {
            log.info("[延迟取消] 订单 {} 状态={}，无需取消", p.getOrderNo(), order.getStatus());
            return;
        }
        if (!orderDao.cancel(p.getOrderNo())) {
            // 走到这里说明上面查完到这个 update 之间被别人改了（比如刚好支付成功），放弃即可
            log.info("[延迟取消] 订单 {} 已被并发修改，跳过", p.getOrderNo());
            return;
        }
        // 回滚库存：MySQL + Redis 都要还，还要放开这个用户的幂等占位
        activityDao.restoreStock(order.getActivityId(), 1);
        seckillService.rollbackRedis(order.getActivityId(), order.getUserId());
        idempotentService.clearAll(order.getUserId());

        eventPublisher.publish(new OrderEvent("CANCELED", p.getOrderNo(), order.getUserId(),
                order.getActivityId(), order.getAmount() == null ? null : order.getAmount().toPlainString(),
                System.currentTimeMillis()));
        log.info("[延迟取消] 订单 {} 超时未支付，已取消并回滚库存", p.getOrderNo());
    }

    /** 收到「支付成功消息」：加积分。消费端一定要幂等，这里用「订单号去重」代替 */
    public void handlePaid(OrderPayload p) {
        String dedupKey = "seckill:points:done:" + p.getOrderNo();
        Boolean first = redis.opsForValue().setIfAbsent(dedupKey, "1",
                java.time.Duration.ofDays(7));
        if (!Boolean.TRUE.equals(first)) {
            log.info("[积分] 订单 {} 已处理过，跳过（消费幂等）", p.getOrderNo());
            return;
        }
        Long points = redis.opsForValue().increment(K_POINTS + p.getUserId(), 10);
        log.info("[积分] 用户 {} +10 分，当前 {} 分（订单 {}）", p.getUserId(), points, p.getOrderNo());
    }

    // ============================================================
    // 三、小工具
    // ============================================================

    public int points(long userId) {
        String v = redis.opsForValue().get(K_POINTS + userId);
        return v == null ? 0 : Integer.parseInt(v);
    }

    private Map<String, Object> result(String status, String ticket, String orderNo, boolean repeat) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("status", status);
        if (ticket != null) {
            m.put("ticket", ticket);
        }
        if (orderNo != null) {
            m.put("orderNo", orderNo);
        }
        m.put("repeat", repeat);
        return m;
    }

    private String genTicket() {
        return "T" + System.currentTimeMillis() + ThreadLocalRandom.current().nextInt(1000, 9999);
    }
}
