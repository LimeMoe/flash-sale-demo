package com.example.seckill.controller;

import com.example.seckill.common.Result;
import com.example.seckill.config.SeckillProperties;
import com.example.seckill.entity.Activity;
import com.example.seckill.service.OrderQueueConsumer;
import com.example.seckill.service.ReconcileService;
import com.example.seckill.service.SeckillService;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api")
public class ActivityController {

    private final SeckillService seckillService;
    private final ReconcileService reconcileService;
    private final OrderQueueConsumer orderQueueConsumer;
    private final StringRedisTemplate redis;
    private final SeckillProperties props;

    public ActivityController(SeckillService seckillService,
                              ReconcileService reconcileService,
                              OrderQueueConsumer orderQueueConsumer,
                              StringRedisTemplate redis,
                              SeckillProperties props) {
        this.seckillService = seckillService;
        this.reconcileService = reconcileService;
        this.orderQueueConsumer = orderQueueConsumer;
        this.redis = redis;
        this.props = props;
    }

    @GetMapping("/activity/list")
    public Result<List<Activity>> list() {
        return Result.ok(seckillService.listActivities());
    }

    @GetMapping("/activity/{id}")
    public Result<Activity> detail(@PathVariable long id) {
        return Result.ok(seckillService.getActivity(id));
    }

    /** 看 Redis 里的库存，回 -1 说明还没预热（或者 Redis 挂了，走降级） */
    @GetMapping("/activity/{id}/stock")
    public Result<Integer> stock(@PathVariable long id) {
        return Result.ok(seckillService.cachedStock(id));
    }

    /** 把 MySQL 库存灌进 Redis，压测前必跑 */
    @PostMapping("/admin/preheat/{id}")
    public Result<Void> preheat(@PathVariable long id) {
        seckillService.preheat(id);
        return Result.ok();
    }

    /** 统计活动剩余库存、有效订单数与 Redis 缓存库存 */
    @GetMapping("/admin/stat/{id}")
    public Result<Map<String, Object>> stat(@PathVariable long id) {
        return Result.ok(seckillService.stat(id));
    }

    /** 清空活动订单、恢复库存并重新预热 */
    @PostMapping("/admin/reset/{id}")
    public Result<Void> reset(@PathVariable long id) {
        seckillService.reset(id);
        return Result.ok();
    }

    /**
     * 三方对账：核对 Redis 库存、MySQL 库存与有效订单表一致性。
     *
     * @param fix true 时以 MySQL 有效订单为准修复 Redis（压测或流量结束后执行）
     */
    @GetMapping("/admin/reconcile/{id}")
    public Result<Map<String, Object>> reconcile(@PathVariable long id,
                                                 @RequestParam(defaultValue = "false") boolean fix) {
        return Result.ok(reconcileService.reconcile(id, fix));
    }

    /** 健康检查：返回 Redis 连通性、降级状态及异步队列统计 */
    @GetMapping("/admin/health")
    public Result<Map<String, Object>> health() {
        Map<String, Object> m = new LinkedHashMap<>();
        String redisState;
        Long queueDepth = 0L;
        try {
            String pong = redis.execute((RedisCallback<String>) connection -> connection.ping());
            redisState = "UP(" + pong + ")";
            Long size = redis.opsForList().size(props.getAsync().getQueueKey());
            queueDepth = size == null ? 0L : size;
        } catch (DataAccessException e) {
            redisState = "DOWN(" + e.getClass().getSimpleName() + ")";
        }
        m.put("redis", redisState);
        m.put("degraded", !redisState.startsWith("UP"));
        m.put("queueDepth", queueDepth);
        m.put("queueConsumed", orderQueueConsumer.getConsumed());
        m.put("queueFailed", orderQueueConsumer.getFailed());
        m.put("rateLimitEnabled", props.getRateLimit().isEnabled());
        return Result.ok(m);
    }
}
