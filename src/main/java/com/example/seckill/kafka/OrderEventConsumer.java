package com.example.seckill.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

/**
 * 订单事件双消费组：g-stats 负责实时统计与 GMV 累加，g-risk 负责 10 秒窗口频次风控。
 * 两个消费组均基于 (type, orderNo) 通过 Redis SETNX 去重，保证重复投递不重复计数。
 */
@Component
public class OrderEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(OrderEventConsumer.class);

    private static final String K_GMV = "seckill:stats:gmv";
    private static final String K_ORDER_COUNT = "seckill:stats:order:count";
    private static final String K_PAID_COUNT = "seckill:stats:paid:count";
    private static final String K_CANCEL_COUNT = "seckill:stats:canceled:count";
    private static final String K_STATS_DEDUP = "seckill:stats:done:";
    private static final String K_RISK_PREFIX = "seckill:risk:";
    private static final String K_RISK_FLAG = "seckill:risk:flag:";
    private static final String K_RISK_DEDUP = "seckill:risk:done:";

    private final StringRedisTemplate redis;
    private final ObjectMapper om;

    public OrderEventConsumer(StringRedisTemplate redis, ObjectMapper om) {
        this.redis = redis;
        this.om = om;
    }

    /** 消费组一：实时统计（按 type + orderNo 幂等去重） */
    @KafkaListener(
            topics = "${seckill.kafka.topic-order-created}",
            groupId = "g-stats",
            autoStartup = "${seckill.kafka.enabled:true}")
    public void onStats(String payload) {
        try {
            OrderEvent e = om.readValue(payload, OrderEvent.class);
            if (!acquireDedup(K_STATS_DEDUP, e, Duration.ofDays(7))) {
                log.debug("[g-stats] 重复事件幂等跳过 type={} orderNo={}", e.getType(), e.getOrderNo());
                return;
            }
            switch (e.getType()) {
                case "CREATED" -> redis.opsForValue().increment(K_ORDER_COUNT);
                case "PAID" -> {
                    redis.opsForValue().increment(K_PAID_COUNT);
                    if (e.getAmount() != null) {
                        redis.opsForValue().increment(K_GMV, Double.parseDouble(e.getAmount()));
                    }
                }
                case "CANCELED" -> redis.opsForValue().increment(K_CANCEL_COUNT);
                default -> { }
            }
        } catch (Exception ex) {
            log.warn("[g-stats] 消费失败 payload={}", payload, ex);
        }
    }

    /** 消费组二：10 秒固定窗口下单频次风控（按 type + orderNo 幂等去重） */
    @KafkaListener(
            topics = "${seckill.kafka.topic-order-created}",
            groupId = "g-risk",
            autoStartup = "${seckill.kafka.enabled:true}")
    public void onRisk(String payload) {
        try {
            OrderEvent e = om.readValue(payload, OrderEvent.class);
            if (!"CREATED".equals(e.getType())) {
                return;
            }
            if (!acquireDedup(K_RISK_DEDUP, e, Duration.ofSeconds(60))) {
                log.debug("[g-risk] 重复事件幂等跳过 orderNo={}", e.getOrderNo());
                return;
            }
            String key = K_RISK_PREFIX + e.getUserId();
            Long n = redis.opsForValue().increment(key);
            if (n != null && n == 1L) {
                redis.expire(key, 10, TimeUnit.SECONDS);
            }
            if (n != null && n > 3) {
                redis.opsForValue().set(K_RISK_FLAG + e.getUserId(), "SUSPECT", 60, TimeUnit.SECONDS);
                log.warn("[g-risk] 用户 {} 在 10 秒内下单 {} 次，标记可疑", e.getUserId(), n);
            }
        } catch (Exception ex) {
            log.warn("[g-risk] 消费失败 payload={}", payload, ex);
        }
    }

    private boolean acquireDedup(String prefix, OrderEvent e, Duration ttl) {
        if (e.getOrderNo() == null || e.getOrderNo().isBlank() || e.getType() == null) {
            return true;
        }
        String dedupKey = prefix + e.getType() + ":" + e.getOrderNo();
        Boolean first = redis.opsForValue().setIfAbsent(dedupKey, "1", ttl);
        return Boolean.TRUE.equals(first);
    }
}
