package com.example.seckill.service;

import com.example.seckill.dao.ActivityDao;
import com.example.seckill.dao.OrderDao;
import com.example.seckill.entity.Activity;
import com.example.seckill.entity.SeckillOrder;
import com.example.seckill.exception.BizException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;

@Service
public class SeckillService {

    private static final Logger log = LoggerFactory.getLogger(SeckillService.class);

    public static final String KEY_ACTIVITY = "seckill:activity:%d";
    public static final String KEY_STOCK    = "seckill:stock:%d";
    public static final String KEY_USER     = "seckill:user:%d";

    /** tryDeductInRedis 的返回值：Redis 不可用，调用方应该降级 */
    public static final int REDIS_UNAVAILABLE = -2;

    private final ActivityDao activityDao;
    private final OrderDao orderDao;
    private final StringRedisTemplate redis;
    private final ObjectMapper objectMapper;
    private final DefaultRedisScript<Long> seckillScript;

    public SeckillService(ActivityDao activityDao,
                          OrderDao orderDao,
                          StringRedisTemplate redis,
                          ObjectMapper objectMapper) {
        this.activityDao = activityDao;
        this.orderDao = orderDao;
        this.redis = redis;
        this.objectMapper = objectMapper;

        this.seckillScript = new DefaultRedisScript<>();
        this.seckillScript.setLocation(new ClassPathResource("lua/seckill.lua"));
        this.seckillScript.setResultType(Long.class);
    }

    // ============================================================
    // 一、查活动：Redis 缓存的入口，你学 Redis 就从这里开始
    // ============================================================

    /**
     * 查活动详情。
     *
     * 【降级】以前这里直接 redis.get()，Redis 一挂接口就 500。
     * 现在 Redis 抛异常时只打日志，直接走数据库 —— 缓存挂了顶多是慢一点，不该让业务不可用。
     * 记住这个判断标准：**缓存是可以丢的，数据不能丢。**
     */
    public Activity getActivity(long activityId) {
        String key = String.format(KEY_ACTIVITY, activityId);

        try {
            String cached = redis.opsForValue().get(key);
            if (cached != null) {
                try {
                    return objectMapper.readValue(cached, Activity.class);
                } catch (Exception e) {
                    log.warn("缓存反序列化失败, key={}", key, e);
                }
            }
        } catch (DataAccessException e) {
            log.warn("Redis 不可用，读活动详情降级走数据库 activityId={}", activityId);
            return activityDao.findById(activityId);
        }

        Activity activity = activityDao.findById(activityId);
        if (activity != null) {
            try {
                redis.opsForValue().set(key, objectMapper.writeValueAsString(activity), Duration.ofMinutes(5));
            } catch (Exception e) {
                log.warn("写缓存失败, key={}", key, e);
            }
        }
        return activity;
    }

    public List<Activity> listActivities() {
        return activityDao.listAll();
    }

    public SeckillOrder getOrder(String orderNo) {
        SeckillOrder order = orderDao.findByOrderNo(orderNo);
        if (order == null) {
            throw new BizException(4005, "订单不存在");
        }
        return order;
    }

    /** Redis 里的库存；没预热返回 -1，Redis 不可用也返回 -1 */
    public int cachedStock(long activityId) {
        try {
            String v = redis.opsForValue().get(String.format(KEY_STOCK, activityId));
            return v == null ? -1 : Integer.parseInt(v);
        } catch (DataAccessException e) {
            log.warn("Redis 不可用，读取库存失败 activityId={}", activityId);
            return -1;
        }
    }

    /**
     * 预热：把 MySQL 的库存灌进 Redis。
     * 线上是在活动开始前跑一个定时任务做这件事，这里手动触发，方便你反复压测。
     */
    public void preheat(long activityId) {
        Activity a = activityDao.findById(activityId);
        if (a == null) {
            throw new BizException(4006, "活动不存在");
        }
        redis.opsForValue().set(String.format(KEY_STOCK, activityId), String.valueOf(a.getAvailableStock()));
        redis.delete(String.format(KEY_USER, activityId));
        redis.delete(String.format(KEY_ACTIVITY, activityId));
        log.info("预热完成 activityId={} stock={}", activityId, a.getAvailableStock());
    }

    /**
     * 重置：清掉这一场的订单、库存改回总量、Redis 也清干净并重新预热。
     * 压测要跑两遍（一遍复现问题、一遍证明修好了），没有这个接口你会很痛苦。
     */
    public void reset(long activityId) {
        Activity a = activityDao.findById(activityId);
        if (a == null) {
            throw new BizException(4006, "活动不存在");
        }
        orderDao.deleteByActivity(activityId);
        activityDao.resetStock(activityId);
        redis.delete(List.of(
                String.format(KEY_STOCK, activityId),
                String.format(KEY_USER, activityId),
                String.format(KEY_ACTIVITY, activityId)));
        preheat(activityId);
        log.info("已重置 activityId={} 库存恢复为 {}", activityId, a.getTotalStock());
    }

    // ============================================================
    // 二、v1：朴素版 —— 故意留了超卖漏洞，用来做"问题复现"
    // ============================================================

    /**
     * 这段代码是错的，而且是新手最常写错的那种错。
     * 顺序：查库存 -> 判断 -> 扣库存 -> 建订单，四步之间没有任何并发保护。
     *
     * 压测 3000 请求 / 1000 库存，你会看到"卖出 2000+ 单，库存还剩 800"。
     * 第 1 天的任务就是把它跑出来并截图。
     */
    public String seckillV1(long userId, long activityId) {
        Activity activity = getActivity(activityId);
        if (activity == null) {
            throw new BizException(4006, "活动不存在");
        }
        checkTime(activity);

        Integer stock = activityDao.findStock(activityId);   // 读
        if (stock == null || stock <= 0) {
            throw new BizException(4001, "已售罄");
        }

        activityDao.updateStockTo(activityId, stock - 1);    // 写：写回"刚才读到的值 - 1"

        return createOrder(userId, activity);
    }

    // ============================================================
    // 三、v2：Redis Lua + 数据库兜底 —— 修好的版本（同步）
    // ============================================================

    /**
     * 两道防线：
     *   1. Redis Lua 脚本：单线程执行，判断+扣减是一个原子操作，把 99% 的流量挡在数据库外；
     *   2. MySQL 的 available_stock >= ?：即使 Redis 和数据库不一致，也扣不穿。
     * 最后 uk_user_activity 唯一索引保证一人一单，连回滚都省了。
     *
     * 【降级】Redis 挂了这个方法不会报错，会自动退化成「纯数据库扣减」：
     * 性能差很多（所有请求都打到 MySQL），但**卖不出超卖**，正确性保住了。
     * 这就是秒杀降级的原则：可以慢，不能错。
     */
    public String seckillV2(long userId, long activityId) {
        Activity activity = getActivity(activityId);
        if (activity == null) {
            throw new BizException(4006, "活动不存在");
        }
        checkTime(activity);

        int code = tryDeductInRedis(userId, activity);
        if (code == REDIS_UNAVAILABLE) {
            log.warn("Redis 不可用，秒杀降级为纯数据库扣减 userId={} activityId={}", userId, activityId);
            return deductByDbOnly(userId, activity);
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
        return persistOrder(userId, activity);
    }

    /**
     * 在 Redis 里原子扣库存 + 记录用户已购。
     *
     * @return 0 成功 / 1 售罄 / 2 超限 / -1 未预热 / -2 Redis 不可用
     */
    public int tryDeductInRedis(long userId, Activity activity) {
        String stockKey = String.format(KEY_STOCK, activity.getId());
        String userKey = String.format(KEY_USER, activity.getId());
        try {
            Long code = redis.execute(seckillScript,
                    List.of(stockKey, userKey),
                    "1",
                    String.valueOf(activity.getLimitPerUser()),
                    String.valueOf(userId));
            if (code == null) {
                throw new BizException(5000, "秒杀脚本执行异常");
            }
            return code.intValue();
        } catch (DataAccessException e) {
            // 连接失败 / 超时，都属于这一类。注意：脚本本身写错抛的是 RedisSystemException，
            // 也会被这里吞掉并降级 —— 所以上线前一定要先单测脚本。
            log.warn("Redis 扣减失败 activityId={} userId={}", activity.getId(), userId, e);
            return REDIS_UNAVAILABLE;
        }
    }

    /**
     * 纯数据库扣减，Redis 不可用时的兜底通道。
     * 少了「用户已购」的 Redis 去重，但唯一索引 uk_user_activity 仍然保证一人一单。
     * 代价：并发全打到 MySQL 上，QPS 会掉一个数量级。这就是降级要付的账。
     */
    private String deductByDbOnly(long userId, Activity activity) {
        int rows = activityDao.deductStock(activity.getId(), 1);
        if (rows == 0) {
            throw new BizException(4001, "已售罄");
        }
        try {
            return createOrder(userId, activity);
        } catch (DuplicateKeyException e) {
            activityDao.restoreStock(activity.getId(), 1);
            throw new BizException(4004, "您已参与过本场活动");
        }
    }

    /**
     * 落库：扣 DB 库存 + 写订单，失败时补偿 Redis。
     * 抽成 public 是因为**异步消费者**也要走这条路径 —— 同步和异步的落库逻辑必须是同一份，
     * 否则两边行为不一致，出了问题你会怀疑人生。
     */
    public String persistOrder(long userId, Activity activity) {
        int rows = activityDao.deductStock(activity.getId(), 1);
        if (rows == 0) {
            rollbackRedis(activity.getId(), userId);
            throw new BizException(4001, "已售罄");
        }
        try {
            return createOrder(userId, activity);
        } catch (DuplicateKeyException e) {
            // 数据库和 Redis 不在一个事务里，只能自己补偿
            rollbackRedis(activity.getId(), userId);
            activityDao.restoreStock(activity.getId(), 1);
            throw new BizException(4004, "您已参与过本场活动");
        }
    }

    /** 补偿：把 Redis 里扣掉的库存和用户记录还回去。Redis 挂了也不能让补偿把主流程拖死 */
    public void rollbackRedis(long activityId, long userId) {
        try {
            redis.opsForValue().increment(String.format(KEY_STOCK, activityId));
            redis.opsForHash().increment(String.format(KEY_USER, activityId), String.valueOf(userId), -1);
        } catch (DataAccessException e) {
            log.error("Redis 补偿失败！activityId={} userId={}，交给对账任务收拾", activityId, userId, e);
        }
    }

    // ============================================================
    // 四、杂项
    // ============================================================

    /** 压测完调用，一眼看出"卖出多少单 / 库存还剩多少"是否对得上 */
    public Map<String, Object> stat(long activityId) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("activityId", activityId);
        m.put("dbStock", activityDao.findStock(activityId));
        m.put("orderCount", orderDao.countByActivity(activityId));
        m.put("redisStock", cachedStock(activityId));
        return m;
    }

    public Activity requireActivity(long activityId) {
        Activity a = getActivity(activityId);
        if (a == null) {
            throw new BizException(4006, "活动不存在");
        }
        return a;
    }

    public void checkTime(Activity a) {
        LocalDateTime now = LocalDateTime.now();
        if (now.isBefore(a.getStartTime())) {
            throw new BizException(4007, "活动未开始");
        }
        if (now.isAfter(a.getEndTime())) {
            throw new BizException(4007, "活动已结束");
        }
    }

    /** 供异步消费者调用：直接建单，库存扣减由调用方先做 */
    public String createOrder(long userId, Activity activity) {
        SeckillOrder order = new SeckillOrder();
        order.setOrderNo(genOrderNo());
        order.setUserId(userId);
        order.setActivityId(activity.getId());
        order.setAmount(activity.getSeckillPrice());
        order.setStatus(0);
        orderDao.insert(order);
        return order.getOrderNo();
    }

    private String genOrderNo() {
        return "SK" + System.currentTimeMillis()
                + String.format("%04d", ThreadLocalRandom.current().nextInt(10000));
    }

    public ActivityDao activityDao() {
        return activityDao;
    }

    public OrderDao orderDao() {
        return orderDao;
    }

    public StringRedisTemplate redis() {
        return redis;
    }
}
