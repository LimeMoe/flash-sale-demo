package com.example.seckill.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;

import java.util.concurrent.TimeUnit;

/**
 * 基于 Redis SETNX 的请求级幂等控制（区分首次、处理中、已完成）。
 *
 * <p>已知边界：Redis 仅覆盖 TTL 时间窗（10 分钟），且极端情况下若占坑后进程崩溃会留下短暂的
 * __PENDING__ key；最终强一致性仍由 MySQL 唯一索引兜底。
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
     * @return null=首次请求；"__PENDING__"=上一请求处理中；其余=已完成的历史订单号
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
            log.warn("幂等组件不可用，降级放行 userId={} requestId={}", userId, requestId, e);
            return null;
        }
    }

    public void finish(long userId, String requestId, String orderNo) {
        if (!StringUtils.hasText(requestId)) {
            return;
        }
        try {
            redis.opsForValue().set(key(userId, requestId), orderNo, TTL_MINUTES, TimeUnit.MINUTES);
        } catch (DataAccessException e) {
            log.warn("幂等结果写入失败 userId={} requestId={}", userId, requestId, e);
        }
    }

    public void release(long userId, String requestId) {
        if (!StringUtils.hasText(requestId)) {
            return;
        }
        try {
            redis.delete(key(userId, requestId));
        } catch (DataAccessException e) {
            log.warn("幂等占位释放失败 userId={} requestId={}", userId, requestId, e);
        }
    }

    /** 按订单关联的 requestId 精确删除幂等键，避免使用阻塞式 KEYS 扫描或误删其他活动键 */
    public void clear(long userId, String requestId) {
        release(userId, requestId);
    }

    public boolean isPending(String state) {
        return PENDING.equals(state);
    }
}
