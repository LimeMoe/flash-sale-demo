package com.example.seckill.service;

import com.example.seckill.config.SeckillProperties;
import com.example.seckill.entity.Activity;
import com.example.seckill.exception.BizException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * 基于 Redis List 的异步下单提交与结果查询服务（v3）。
 * 请求线程完成 Redis 原子扣减与入队后立即返回 ticket，落库由 {@link OrderQueueConsumer} 异步执行。
 */
@Service
public class AsyncOrderService {

    private static final Logger log = LoggerFactory.getLogger(AsyncOrderService.class);

    private static final String RESULT_KEY = "seckill:result:%s";
    private static final long RESULT_TTL_MINUTES = 30;

    private final StringRedisTemplate redis;
    private final SeckillProperties props;
    private final SeckillService seckillService;
    private final ObjectMapper objectMapper;

    public AsyncOrderService(StringRedisTemplate redis,
                             SeckillProperties props,
                             SeckillService seckillService,
                             ObjectMapper objectMapper) {
        this.redis = redis;
        this.props = props;
        this.seckillService = seckillService;
        this.objectMapper = objectMapper;
    }

    public String submit(long userId, long activityId) {
        return submit(userId, activityId, null);
    }

    /** 提交异步下单任务并返回排队凭证 ticket */
    public String submit(long userId, long activityId, String requestId) {
        Activity activity = seckillService.requireActivity(activityId);
        seckillService.checkTime(activity);

        int code = seckillService.tryDeductInRedis(userId, activity);
        if (code == SeckillService.REDIS_UNAVAILABLE) {
            throw new BizException(5001, "异步通道暂不可用（Redis 异常），请改调 /api/seckill/v2/" + activityId);
        }
        if (code == -1) {
            throw new BizException(4002, "活动未预热，请先 POST /api/admin/preheat/" + activityId);
        }
        if (code == 1) {
            throw new BizException(4001, "已售罄");
        }
        if (code == 2) {
            throw new BizException(4003, "超过限购数量");
        }

        String ticket = genTicket();
        String payload = requestId == null || requestId.isBlank()
                ? userId + "|" + activityId + "|" + ticket
                : userId + "|" + activityId + "|" + ticket + "|" + requestId;
        try {
            // 先写入 PENDING 再入队，避免消费者先行写入 SUCCESS 后被覆盖
            redis.opsForValue().set(resultKey(ticket), json("PENDING", null, "排队中"),
                    RESULT_TTL_MINUTES, TimeUnit.MINUTES);
            redis.opsForList().leftPush(props.getAsync().getQueueKey(), payload);
        } catch (DataAccessException e) {
            log.error("入队失败 userId={} activityId={}", userId, activityId, e);
            seckillService.rollbackRedis(activityId, userId);
            throw new BizException(5001, "排队失败，请重试");
        }
        return ticket;
    }

    /** 查排队结果：PENDING / SUCCESS / FAILED */
    public Map<String, Object> getResult(String ticket) {
        String raw;
        try {
            raw = redis.opsForValue().get(resultKey(ticket));
        } catch (DataAccessException e) {
            throw new BizException(5001, "结果查询暂不可用");
        }
        if (raw == null) {
            throw new BizException(4008, "凭证不存在或已过期");
        }
        try {
            return objectMapper.readValue(raw, Map.class);
        } catch (Exception e) {
            throw new BizException(5000, "结果解析失败");
        }
    }

    /** 消费者把最终结果写回来 */
    public void writeResult(String ticket, String status, String orderNo, String msg) {
        try {
            redis.opsForValue().set(resultKey(ticket), json(status, orderNo, msg),
                    RESULT_TTL_MINUTES, TimeUnit.MINUTES);
        } catch (DataAccessException e) {
            log.error("写回排队结果失败 ticket={} status={}", ticket, status, e);
        }
    }

    private String json(String status, String orderNo, String msg) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("status", status);
        m.put("orderNo", orderNo);
        m.put("msg", msg);
        try {
            return objectMapper.writeValueAsString(m);
        } catch (Exception e) {
            return "{\"status\":\"" + status + "\"}";
        }
    }

    private String resultKey(String ticket) {
        return String.format(RESULT_KEY, ticket);
    }

    private String genTicket() {
        return "T" + System.currentTimeMillis()
                + String.format("%04d", ThreadLocalRandom.current().nextInt(10000));
    }
}
