package com.example.seckill.service;

import com.example.seckill.config.SeckillProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.scripting.support.ResourceScriptSource;
import org.springframework.stereotype.Service;

import java.util.Collections;

/**
 * 基于 Redis Lua 的分布式令牌桶限流（用户级 + IP 级）。
 * Redis 不可用时默认 fail-open 放行，避免缓存抖动阻断正常下单。
 */
@Service
public class RateLimitService {

    private static final Logger log = LoggerFactory.getLogger(RateLimitService.class);

    private final StringRedisTemplate redis;
    private final SeckillProperties props;
    private final DefaultRedisScript<Long> script;

    public RateLimitService(StringRedisTemplate redis, SeckillProperties props) {
        this.redis = redis;
        this.props = props;
        this.script = new DefaultRedisScript<>();
        this.script.setScriptSource(new ResourceScriptSource(new ClassPathResource("lua/rate_limit.lua")));
        this.script.setResultType(Long.class);
    }

    /**
     * 取一个令牌。
     *
     * @param scene 场景名，会拼进 key，方便你在 redis-cli 里区分是谁被限流了
     * @param who   身份，比如 userId 或客户端 IP
     * @return true 放行，false 限流
     */
    public boolean tryAcquire(String scene, String who, int capacity, int rate) {
        if (!props.getRateLimit().isEnabled()) {
            return true;
        }
        String key = "seckill:rate:" + scene + ":" + who;
        try {
            Long pass = redis.execute(
                    script,
                    Collections.singletonList(key),
                    String.valueOf(capacity),
                    String.valueOf(rate),
                    String.valueOf(System.currentTimeMillis()),
                    "1");
            return pass != null && pass == 1L;
        } catch (DataAccessException e) {
            // 限流组件异常时采取 fail-open 放行，优先保障主交易链路可用
            log.warn("限流器不可用，本次放行 scene={} who={}", scene, who, e);
            return true;
        }
    }

    /** 用户维度限流：一个人刷接口，挡的就是他 */
    public boolean allowUser(long userId) {
        SeckillProperties.RateLimit c = props.getRateLimit();
        return tryAcquire("user", String.valueOf(userId), c.getUserCapacity(), c.getUserRate());
    }

    /** IP 维度限流：挡住同一台机器上的脚本批量刷 */
    public boolean allowIp(String ip) {
        SeckillProperties.RateLimit c = props.getRateLimit();
        return tryAcquire("ip", ip, c.getIpCapacity(), c.getIpRate());
    }
}
