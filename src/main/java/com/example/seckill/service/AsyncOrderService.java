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
 * 异步下单：请求线程只做「Redis 扣库存 + 丢进队列」，真正的落库交给后台线程。
 *
 * 为什么这么做？同步版一单要经历：Redis 往返 + 扣 MySQL 库存 + 插订单 + 提交事务，
 * 大概 5~8ms。3000 个请求 ÷ 200 并发 × 6ms ≈ 90ms 的墙，再往上加并发只会排队。
 *
 * 异步版请求线程里只剩一次 Redis 脚本 + 一次 LPUSH，大约 1~2ms，
 * 落库那 5~8ms 被挪到后台线程里用「攒着批量做」的方式吃掉。
 * 用户拿到的不是订单号，而是一个 ticket（排队凭证），前端拿着 ticket 轮询结果。
 *
 * 这就是「削峰填谷」：把瞬间的 3000 个尖峰请求，摊平到后台 3 秒里匀速消化。
 *
 * ⚠️ 异步的代价（面试必问，你想清楚再写进简历）：
 *   1. 用户看到的是「排队中」，体验比同步差，必须给前端做轮询或推送；
 *   2. 链路变长，Redis 队列成了新的单点。所以队列必须做持久化（RDB/AOF）和死信兜底；
 *   3. 出了问题排查更难 —— 请求成功了但订单没生成，用户来投诉，你得有个地方能查 ticket。
 *      所以我们把每一步的结果都写回 Redis，并且有对账任务兜底。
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

    /**
     * 提交一个秒杀请求。
     *
     * @return ticket，前端拿它去 /api/seckill/result/{ticket} 轮询
     */
    public String submit(long userId, long activityId) {
        Activity activity = seckillService.requireActivity(activityId);
        seckillService.checkTime(activity);

        int code = seckillService.tryDeductInRedis(userId, activity);
        if (code == SeckillService.REDIS_UNAVAILABLE) {
            // 异步链路本身就建在 Redis 队列上，Redis 挂了没法降级到队列，只能让用户走 v2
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
        try {
            // 先把结果置成"排队中"，再入队。
            // 顺序不能反：如果先入队，消费者可能在你还来不及写 PENDING 的时候就把 SUCCESS 写进去了，
            // 然后你这一句把 SUCCESS 覆盖成 PENDING —— 用户永远等不到结果。
            redis.opsForValue().set(resultKey(ticket), json("PENDING", null, "排队中"),
                    RESULT_TTL_MINUTES, TimeUnit.MINUTES);
            redis.opsForList().leftPush(props.getAsync().getQueueKey(),
                    userId + "|" + activityId + "|" + ticket);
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
