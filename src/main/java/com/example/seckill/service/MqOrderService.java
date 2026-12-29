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
 * 编排 RocketMQ 异步下单、延迟取消、支付加积分及 Kafka 事件发布。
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

    /** v4 下单入口：双重限流 -> 幂等 -> Redis Lua 原子扣减 -> 发送 RocketMQ 消息并立即返回 ticket */
    public Map<String, Object> submit(long userId, long activityId, String requestId, String clientIp) {
        if (!producer.isReady()) {
            throw new BizException(5002, "RocketMQ 未连接，请改用 /api/seckill/v2 或 /api/seckill/v3");
        }

        if (!rateLimitService.allowUser(userId)) {
            throw new BizException(4009, "请求过于频繁，请稍后再试");
        }
        if (clientIp != null && !clientIp.isBlank() && !rateLimitService.allowIp(clientIp)) {
            throw new BizException(4009, "当前网络请求过多，请稍后再试");
        }

        String prev = idempotentService.tryLock(userId, requestId);
        if (prev != null) {
            if (idempotentService.isPending(prev)) {
                throw new BizException(4010, "上一次请求还在处理中，请用 ticket 查询结果");
            }
            return result("SUCCESS", null, prev, true);
        }

        Activity activity = seckillService.requireActivity(activityId);
        seckillService.checkTime(activity);
        int code = seckillService.tryDeductInRedis(userId, activity);
        if (code != 0) {
            idempotentService.release(userId, requestId);
            switch (code) {
                case -1 -> throw new BizException(4002, "活动未预热，请先 POST /api/admin/preheat/" + activityId);
                case 1 -> throw new BizException(4001, "已售罄");
                case 2 -> throw new BizException(4003, "超过限购数量");
                default -> throw new BizException(5001, "Redis 不可用，请改用 /api/seckill/v2（支持自动降级）");
            }
        }

        String ticket = genTicket();
        asyncOrderService.writeResult(ticket, "PENDING", null, "已提交到 RocketMQ，等待落库");
        boolean sent = producer.sendOrder(new OrderMessage(
                userId, activityId, ticket, requestId, System.currentTimeMillis()));
        if (!sent) {
            seckillService.rollbackRedis(activityId, userId);
            idempotentService.release(userId, requestId);
            asyncOrderService.writeResult(ticket, "FAILED", null, "消息发送失败");
            throw new BizException(5002, "系统繁忙，请重试");
        }
        return result("PENDING", ticket, null, false);
    }

    /**
     * 消费下单消息：幂等校验 -> 事务性落库 -> 回写结果 -> 发送延迟关单消息 -> 发布 Kafka 事件。
     */
    public void handleOrderCreated(OrderMessage m) {
        if (m.getTicket() != null && !m.getTicket().isBlank()) {
            SeckillOrder existing = orderDao.findByTicket(m.getTicket());
            if (existing != null) {
                log.info("[下单消费] 重复消息幂等跳过 ticket={} orderNo={}", m.getTicket(), existing.getOrderNo());
                asyncOrderService.writeResult(m.getTicket(), "SUCCESS", existing.getOrderNo(), "抢购成功，请尽快支付");
                idempotentService.finish(m.getUserId(), m.getRequestId(), existing.getOrderNo());
                return;
            }
        }

        Activity activity = seckillService.requireActivity(m.getActivityId());
        String orderNo;
        try {
            orderNo = seckillService.persistOrder(m.getUserId(), activity, m.getRequestId(), m.getTicket(), true);
        } catch (BizException e) {
            log.warn("[下单消费] 业务失败 user={} activity={}: {}", m.getUserId(), m.getActivityId(), e.getMessage());
            asyncOrderService.writeResult(m.getTicket(), "FAILED", null, e.getMessage());
            idempotentService.release(m.getUserId(), m.getRequestId());
            return;
        }

        asyncOrderService.writeResult(m.getTicket(), "SUCCESS", orderNo, "抢购成功，请尽快支付");
        idempotentService.finish(m.getUserId(), m.getRequestId(), orderNo);

        boolean delayOk = producer.sendDelayCancel(new OrderPayload(orderNo, m.getUserId(), m.getActivityId()));
        if (!delayOk) {
            log.warn("延迟取消消息发送失败 orderNo={}，需由补偿任务兜底", orderNo);
        }

        BigDecimal amount = activity.getSeckillPrice();
        eventPublisher.publish(new OrderEvent("CREATED", orderNo, m.getUserId(), m.getActivityId(),
                amount == null ? null : amount.toPlainString(), System.currentTimeMillis()));
    }

    /** 消费延迟消息：仅在订单仍为待支付(0)时通过条件更新关单并回滚库存、精确释放幂等键 */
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
            log.info("[延迟取消] 订单 {} 已被并发修改，跳过", p.getOrderNo());
            return;
        }
        activityDao.restoreStock(order.getActivityId(), 1);
        seckillService.rollbackRedis(order.getActivityId(), order.getUserId());
        idempotentService.clear(order.getUserId(), order.getRequestId());

        eventPublisher.publish(new OrderEvent("CANCELED", p.getOrderNo(), order.getUserId(),
                order.getActivityId(), order.getAmount() == null ? null : order.getAmount().toPlainString(),
                System.currentTimeMillis()));
        log.info("[延迟取消] 订单 {} 超时未支付，已取消并回滚库存", p.getOrderNo());
    }

    /** 消费支付成功消息：按订单号 SETNX 去重，保证重复投递只加一次积分 */
    public void handlePaid(OrderPayload p) {
        String dedupKey = "seckill:points:done:" + p.getOrderNo();
        Boolean first = redis.opsForValue().setIfAbsent(dedupKey, "1",
                java.time.Duration.ofDays(7));
        if (!Boolean.TRUE.equals(first)) {
            log.info("[积分] 订单 {} 已处理过，幂等跳过", p.getOrderNo());
            return;
        }
        Long points = redis.opsForValue().increment(K_POINTS + p.getUserId(), 10);
        log.info("[积分] 用户 {} +10 分，当前 {} 分（订单 {}）", p.getUserId(), points, p.getOrderNo());
    }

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
