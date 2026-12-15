package com.example.seckill.controller;

import com.example.seckill.common.Result;
import com.example.seckill.entity.SeckillOrder;
import com.example.seckill.exception.BizException;
import com.example.seckill.service.MqOrderService;
import com.example.seckill.service.PaymentService;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

/**
 * v4 及之后的接口：MQ 相关的都在这里，和原来的 v1~v3 分开，方便对比。
 */
@RestController
@RequestMapping("/api")
public class OrderController {

    private final MqOrderService mqOrderService;
    private final PaymentService paymentService;
    private final StringRedisTemplate redis;

    public OrderController(MqOrderService mqOrderService,
                           PaymentService paymentService,
                           StringRedisTemplate redis) {
        this.mqOrderService = mqOrderService;
        this.paymentService = paymentService;
        this.redis = redis;
    }

    /**
     * v4：RocketMQ 削峰版下单。
     * <p>
     * 和 v2 的区别只有一处 —— 落库从「同步做」变成「发消息让消费者做」。
     * Redis 扣减、限流、幂等三件事完全一样。
     */
    @PostMapping("/seckill/v4/{activityId}")
    public Result<Map<String, Object>> seckillV4(@PathVariable long activityId,
                                                 @RequestParam long userId,
                                                 @RequestParam(required = false) String requestId) {
        String rid = (requestId == null || requestId.isBlank()) ? UUID.randomUUID().toString() : requestId;
        return Result.ok(mqOrderService.submit(userId, activityId, rid));
    }

    /** 支付：发事务消息，本地事务改状态，成功后异步加积分 */
    @PostMapping("/order/pay/{orderNo}")
    public Result<Map<String, Object>> pay(@PathVariable String orderNo) {
        return Result.ok(paymentService.pay(orderNo));
    }

    @GetMapping("/order/{orderNo}")
    public Result<SeckillOrder> order(@PathVariable String orderNo) {
        SeckillOrder o = paymentService.getOrder(orderNo);
        if (o == null) {
            throw new BizException(4006, "订单不存在：" + orderNo);
        }
        return Result.ok(o);
    }

    /** 查积分：证明「支付 → 事务消息 → 积分消费者」这条链路真的通了 */
    @GetMapping("/points/{userId}")
    public Result<Map<String, Object>> points(@PathVariable long userId) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("userId", userId);
        m.put("points", mqOrderService.points(userId));
        m.put("suspicious", redis.hasKey("seckill:risk:flag:" + userId));
        return Result.ok(m);
    }

    /** Kafka 两个消费组算出来的统计，用来证明「一条消息、多个下游」 */
    @GetMapping("/admin/stats")
    public Result<Map<String, Object>> stats() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("kafkaOrderCount", num("seckill:stats:order:count"));
        m.put("kafkaPaidCount", num("seckill:stats:paid:count"));
        m.put("kafkaCanceledCount", num("seckill:stats:canceled:count"));
        m.put("kafkaGmv", decimal("seckill:stats:gmv"));
        return Result.ok(m);
    }

    private long num(String key) {
        String v = redis.opsForValue().get(key);
        return v == null ? 0 : Long.parseLong(v);
    }

    private String decimal(String key) {
        String v = redis.opsForValue().get(key);
        return v == null ? "0" : v;
    }
}
