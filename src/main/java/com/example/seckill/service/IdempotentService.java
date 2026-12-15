package com.example.seckill.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * 幂等：同一个请求（同一个 requestId）不管发多少次，只产生一单。
 *
 * 为什么需要它？秒杀里最常见的线上事故是「用户点了一次，订单扣了两次」。
 * 原因通常是网络超时：用户点了，服务端处理完了，但响应在返回路上丢了，
 * 用户看到转圈就再点一次 —— 服务端收到两个一模一样的请求，扣两次库存。
 * 唯一索引能兜住「同一用户同一活动只能下一单」，但兜不住「同一用户抢两件商品」，
 * 也兜不住「扣库存成功、写订单失败」之后的重试。所以要在入口做幂等。
 *
 * 实现：SET NX（不存在才写入）。第一个请求写进去并拿到锁，后续的会失败，
 * 失败时去读一下当前值是「处理中」还是「已经出结果了」，直接返回结果给用户。
 *
 * ⚠️ 这个实现有三个已知的边界，被问到要主动说出来（说出来是加分，被问出来是减分）：
 *   1. 只覆盖 Redis 里 TTL 内的时间窗（这里 10 分钟），超时后的重试仍可能重复；
 *   2. 我们写完 Redis 才去写数据库，中间宕机会留下「处理中」的僵尸 key，
 *      用户会一直收到「处理中」。生产上要配一个定时清理，或者把状态写进数据库；
 *   3. 单靠 Redis 不是绝对的，真正的强幂等要靠数据库唯一索引兜底（我们已经有了）。
 */
@Service
public class IdempotentService {

    private static final Logger log = LoggerFactory.getLogger(IdempotentService.class);

    private static final String PREFIX = "seckill:idem:";
    private static final String PENDING = "__PENDING__";
    private static final long TTL_MINUTES = 10;

    private final StringRedisTemplate redis;

    public IdempotentService(StringRedisTemplate redis) {
        this.redis = redis;
    }

    private String key(long userId, String requestId) {
        return PREFIX + userId + ":" + requestId;
    }

    /**
     * 尝试占位。
     *
     * @return 返回 null 表示「首次请求，你去干活」；
     *         返回 "__PENDING__" 表示「上一个请求还没处理完」；
     *         返回订单号表示「这个请求之前已经成功过，直接把这个结果还给他」。
     */
    public String tryLock(long userId, String requestId) {
        String k = key(userId, requestId);
        try {
            Boolean ok = redis.opsForValue().setIfAbsent(k, PENDING, TTL_MINUTES, TimeUnit.MINUTES);
            if (Boolean.TRUE.equals(ok)) {
                return null;
            }
            String prev = redis.opsForValue().get(k);
            return prev == null ? null : prev;
        } catch (DataAccessException e) {
            // Redis 挂了：幂等失效但下单还得继续。这是「降级」，务必想清楚取舍。
            log.warn("幂等组件不可用，本次不做幂等校验 userId={} requestId={}", userId, requestId, e);
            return null;
        }
    }

    /** 处理成功，把订单号写回去，这样重试的请求能拿到同一个结果 */
    public void finish(long userId, String requestId, String orderNo) {
        try {
            redis.opsForValue().set(key(userId, requestId), orderNo, TTL_MINUTES, TimeUnit.MINUTES);
        } catch (DataAccessException e) {
            log.warn("幂等结果写入失败 userId={} requestId={}", userId, requestId, e);
        }
    }

    /** 业务失败（售罄、超限），释放占位，允许用户重试 */
    public void release(long userId, String requestId) {
        try {
            redis.delete(key(userId, requestId));
        } catch (DataAccessException e) {
            log.warn("幂等占位释放失败 userId={} requestId={}", userId, requestId, e);
        }
    }

    public boolean isPending(String state) {
        return PENDING.equals(state);
    }

    /**
     * 订单被取消时，把这个用户所有的幂等占位清掉，否则他永远买不了（每个新 requestId 都会被当成重复请求）。
     * <p>
     * 用 keys 扫描在生产上是要避免的（O(N) 且阻塞），这里订单量小可以用。
     * 生产做法：把 requestId 一起存进订单表，取消时按 (userId, requestId) 精确删除。
     */
    public void clearAll(long userId) {
        try {
            Set<String> keys = redis.keys(PREFIX + userId + ":*");
            if (keys != null && !keys.isEmpty()) {
                redis.delete(keys);
            }
        } catch (DataAccessException e) {
            log.warn("幂等占位清理失败 userId={}", userId, e);
        }
    }
}
