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
 * 限流。为什么限流要放在最前面？
 *
 * 秒杀接口是所有请求的第一道门，正常情况下 90% 的请求注定失败（已售罄）。
 * 这些请求如果都进到业务逻辑里，就算业务逻辑没错，Tomcat 线程池和数据库连接池也会被打满，
 * 结果是「本来就该失败的人，把本该成功的人也拖死了」。限流的作用是在门口就把他们拦掉。
 *
 * 为什么用 Redis 做而不是本地 Guava RateLimiter？
 * 因为服务要部署多台，本地限流是「每台各限 1000」，实际总量是 1000 × 台数，
 * 扩缩容的时候阈值就失控了。Redis 是全局共享的计数器，多台机器看到的是同一个桶。
 *
 * 用令牌桶而不是固定窗口计数器？
 * 固定窗口在窗口切换的临界点会放过 2 倍的请求（59 秒来 100 个、61 秒又来 100 个），
 * 令牌桶用「按时间连续补充」解决了这个问题。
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
            // 限流器自己挂了，不能让整个秒杀一起挂 —— 这里选择 fail-open（放行）。
            // 反过来说：如果你做的是「防刷钱」的场景，就该 fail-close（一律拒绝）。
            // 这是个需要自己权衡的决定，面试被问到能答上来就是加分。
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
