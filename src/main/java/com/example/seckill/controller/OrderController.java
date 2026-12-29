package com.example.seckill.controller;

import com.example.seckill.common.Result;
import com.example.seckill.entity.SeckillOrder;
import com.example.seckill.exception.BizException;
import com.example.seckill.service.MqOrderService;
import com.example.seckill.service.PaymentService;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.util.StringUtils;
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
 * RocketMQ 与 Kafka 相关接口（v4 异步下单、支付、积分、统计）。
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

    /** v4：RocketMQ 削峰下单（含用户级 + IP 级双重限流） */
    @PostMapping("/seckill/v4/{activityId}")
    public Result<Map<String, Object>> seckillV4(@PathVariable long activityId,
                                                 @RequestParam long userId,
                                                 @RequestParam(required = false) String requestId,
                                                 HttpServletRequest request) {
        String rid = StringUtils.hasText(requestId) ? requestId : UUID.randomUUID().toString();
        return Result.ok(mqOrderService.submit(userId, activityId, rid, clientIp(request)));
    }

    /** 支付：通过 RocketMQ 事务消息保证改订单状态与发积分消息最终一致 */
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

    @GetMapping("/points/{userId}")
    public Result<Map<String, Object>> points(@PathVariable long userId) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("userId", userId);
        m.put("points", mqOrderService.points(userId));
        m.put("suspicious", redis.hasKey("seckill:risk:flag:" + userId));
        return Result.ok(m);
    }

    @GetMapping("/admin/stats")
    public Result<Map<String, Object>> stats() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("kafkaOrderCount", num("seckill:stats:order:count"));
        m.put("kafkaPaidCount", num("seckill:stats:paid:count"));
        m.put("kafkaCanceledCount", num("seckill:stats:canceled:count"));
        m.put("kafkaGmv", decimal("seckill:stats:gmv"));
        return Result.ok(m);
    }

    private String clientIp(HttpServletRequest request) {
        String ip = request.getHeader("X-Forwarded-For");
        if (StringUtils.hasText(ip) && !"unknown".equalsIgnoreCase(ip)) {
            int i = ip.indexOf(',');
            return i > 0 ? ip.substring(0, i).trim() : ip.trim();
        }
        return request.getRemoteAddr();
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
