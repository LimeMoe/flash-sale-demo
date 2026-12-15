package com.example.seckill.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

/**
 * 同一条 Kafka 消息，被两个**互不相干**的下游消费。
 *
 * <p>这就是 Kafka 相对于「生产者直接调下游接口」的核心价值：
 * <ul>
 *   <li>消费组 g-stats：算成交额、下单数 —— 运营要看</li>
 *   <li>消费组 g-risk：同一个用户短时间狂下单 → 风控标记 —— 安全要看</li>
 * </ul>
 * 两个组各自维护自己的 offset，谁挂了、谁积压了，都互不影响。
 * 明天要加「发短信」，再加一个组就行，订单服务完全不用改。
 *
 * <p>面试常问：「两个消费组会不会重复消费？」会 —— 消息是广播给不同组的，组内才是分摊。
 * 所以每个消费者都要自己保证幂等（这里统计是累加，天然允许重放；风控用计数窗口，重放也只是多计一次）。
 */
@Component
public class OrderEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(OrderEventConsumer.class);

    private static final String K_GMV = "seckill:stats:gmv";
    private static final String K_ORDER_COUNT = "seckill:stats:order:count";
    private static final String K_PAID_COUNT = "seckill:stats:paid:count";
    private static final String K_CANCEL_COUNT = "seckill:stats:canceled:count";
    private static final String K_RISK_PREFIX = "seckill:risk:";
    private static final String K_RISK_FLAG = "seckill:risk:flag:";

    private final StringRedisTemplate redis;
    private final ObjectMapper om;

    public OrderEventConsumer(StringRedisTemplate redis, ObjectMapper om) {
        this.redis = redis;
        this.om = om;
    }

    /** 消费组一：数据统计（累计 GMV、订单数） */
    @KafkaListener(
            topics = "${seckill.kafka.topic-order-created}",
            groupId = "g-stats",
            autoStartup = "${seckill.kafka.enabled:true}")
    public void onStats(String payload) {
        try {
            OrderEvent e = om.readValue(payload, OrderEvent.class);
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

    /** 消费组二：风控（10 秒窗口内同一用户下单超过 3 次就标记） */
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
            String key = K_RISK_PREFIX + e.getUserId();
            Long n = redis.opsForValue().increment(key);
            if (n != null && n == 1L) {
                redis.expire(key, 10, TimeUnit.SECONDS);   // 固定窗口：10 秒
            }
            if (n != null && n > 3) {
                redis.opsForValue().set(K_RISK_FLAG + e.getUserId(), "SUSPECT", 60, TimeUnit.SECONDS);
                log.warn("[g-risk] 用户 {} 在 10 秒内下单 {} 次，标记可疑", e.getUserId(), n);
            }
        } catch (Exception ex) {
            log.warn("[g-risk] 消费失败 payload={}", payload, ex);
        }
    }
}
