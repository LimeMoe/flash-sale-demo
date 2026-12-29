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
import org.springframework.data.redis.RedisSystemException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;

/**
 * 秒杀核心服务：活动缓存、Redis Lua 原子扣减、事务性落库、降级与原子回滚。
 */
@Service
public class SeckillService {

    private static final Logger log = LoggerFactory.getLogger(SeckillService.class);

    public static final String KEY_ACTIVITY = "seckill:activity:%d";
    public static final String KEY_STOCK    = "seckill:stock:%d";
    public static final String KEY_USER     = "seckill:user:%d";

    /** tryDeductInRedis 返回值：Redis 连接不可用，调用方应触发降级 */
    public static final int REDIS_UNAVAILABLE = -2;

    private final ActivityDao activityDao;
    private final OrderDao orderDao;
    private final StringRedisTemplate redis;
    private final ObjectMapper objectMapper;
    private final TransactionTemplate txTemplate;
    private final DefaultRedisScript<Long> seckillScript;
    private final DefaultRedisScript<Long> rollbackScript;

    public SeckillService(ActivityDao activityDao,
                          OrderDao orderDao,
                          StringRedisTemplate redis,
                          ObjectMapper objectMapper,
                          PlatformTransactionManager txManager) {
        this.activityDao = activityDao;
        this.orderDao = orderDao;
        this.redis = redis;
        this.objectMapper = objectMapper;
        this.txTemplate = new TransactionTemplate(txManager);

        this.seckillScript = new DefaultRedisScript<>();
        this.seckillScript.setLocation(new ClassPathResource("lua/seckill.lua"));
        this.seckillScript.setResultType(Long.class);

        this.rollbackScript = new DefaultRedisScript<>();
        this.rollbackScript.setLocation(new ClassPathResource("lua/rollback.lua"));
        this.rollbackScript.setResultType(Long.class);
    }

    /** 读取活动详情；Redis 异常时降级直查数据库 */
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

    public int cachedStock(long activityId) {
        try {
            String v = redis.opsForValue().get(String.format(KEY_STOCK, activityId));
            return v == null ? -1 : Integer.parseInt(v);
        } catch (DataAccessException e) {
            log.warn("Redis 不可用，读取库存失败 activityId={}", activityId);
            return -1;
        }
    }

    /** 将 MySQL 可用库存预热至 Redis 并清理旧的已购名单与活动缓存 */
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

    /** 清空活动订单、恢复库存并重新预热，用于可重复压测 */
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

    /**
     * v1 基线版本（故意保留先读后写竞态漏洞，用于复现超卖）。
     */
    public String seckillV1(long userId, long activityId) {
        Activity activity = getActivity(activityId);
        if (activity == null) {
            throw new BizException(4006, "活动不存在");
        }
        checkTime(activity);

        Integer stock = activityDao.findStock(activityId);
        if (stock == null || stock <= 0) {
            throw new BizException(4001, "已售罄");
        }

        activityDao.updateStockTo(activityId, stock - 1);
        return createOrder(userId, activity, null, null);
    }

    public String seckillV2(long userId, long activityId) {
        return seckillV2(userId, activityId, null);
    }

    /**
     * v2 同步秒杀：Redis Lua 原子预扣 + MySQL 事务性条件更新与唯一索引兜底。
     * Redis 不可用时自动降级为纯 MySQL 条件更新。
     */
    public String seckillV2(long userId, long activityId, String requestId) {
        Activity activity = getActivity(activityId);
        if (activity == null) {
            throw new BizException(4006, "活动不存在");
        }
        checkTime(activity);

        int code = tryDeductInRedis(userId, activity);
        if (code == REDIS_UNAVAILABLE) {
            log.warn("Redis 不可用，降级为纯 MySQL 扣减 userId={} activityId={}", userId, activityId);
            return deductByDbOnly(userId, activity, requestId);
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
        return persistOrder(userId, activity, requestId, null, true);
    }

    /**
     * 在 Redis 中原子扣库存并记录用户已购计数。
     *
     * @return 0=成功 / 1=售罄 / 2=超限购 / -1=未预热 / -2=Redis 不可用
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
        } catch (RedisSystemException e) {
            // 区分 Lua 脚本语法/数据错误与连接中断，避免脚本 bug 被静默吞掉伪装成降级
            log.error("Redis Lua 脚本执行失败 activityId={} userId={}", activity.getId(), userId, e);
            throw new BizException(5000, "秒杀脚本执行错误");
        } catch (DataAccessException e) {
            log.warn("Redis 连接不可用 activityId={} userId={}", activity.getId(), userId, e);
            return REDIS_UNAVAILABLE;
        }
    }

    private String deductByDbOnly(long userId, Activity activity, String requestId) {
        String orderNo;
        try {
            orderNo = txTemplate.execute(status -> {
                int rows = activityDao.deductStock(activity.getId(), 1);
                if (rows == 0) {
                    throw new BizException(4001, "已售罄");
                }
                return createOrder(userId, activity, requestId, null);
            });
        } catch (DuplicateKeyException e) {
            // 事务已自动回滚 deductStock
            throw new BizException(4004, "您已参与过本场活动");
        }
        return orderNo;
    }

    public String persistOrder(long userId, Activity activity) {
        return persistOrder(userId, activity, null, null, true);
    }

    /**
     * 事务性落库：扣减 DB 库存与插入订单在同一数据库事务内完成。
     *
     * <p>针对 MQ 至少一次投递场景：若携带 ticket 且订单表已存在同 ticket 记录，
     * 视为重复投递，直接幂等返回原订单号且<b>不回滚 Redis、不加回 DB 库存</b>。
     */
    public String persistOrder(long userId,
                               Activity activity,
                               String requestId,
                               String ticket,
                               boolean rollbackRedisOnDuplicate) {
        if (ticket != null && !ticket.isBlank()) {
            SeckillOrder existing = orderDao.findByTicket(ticket);
            if (existing != null) {
                log.info("检测到同 ticket 重复落库请求，幂等返回 ticket={} orderNo={}", ticket, existing.getOrderNo());
                return existing.getOrderNo();
            }
        }

        try {
            return txTemplate.execute(status -> {
                int rows = activityDao.deductStock(activity.getId(), 1);
                if (rows == 0) {
                    status.setRollbackOnly();
                    rollbackRedis(activity.getId(), userId);
                    throw new BizException(4001, "已售罄");
                }
                return createOrder(userId, activity, requestId, ticket);
            });
        } catch (DuplicateKeyException e) {
            // 事务已自动回滚 deductStock，无需手动 restoreStock
            if (ticket != null && !ticket.isBlank()) {
                SeckillOrder existing = orderDao.findByTicket(ticket);
                if (existing != null) {
                    log.info("并发重复消费命中唯一索引，幂等返回 ticket={} orderNo={}", ticket, existing.getOrderNo());
                    return existing.getOrderNo();
                }
            }
            if (rollbackRedisOnDuplicate) {
                rollbackRedis(activity.getId(), userId);
            }
            throw new BizException(4004, "您已参与过本场活动");
        }
    }

    /** 通过 Lua 原子脚本回滚 Redis 库存与已购计数，计数归零时删除 hash field */
    public void rollbackRedis(long activityId, long userId) {
        try {
            redis.execute(rollbackScript,
                    List.of(String.format(KEY_STOCK, activityId), String.format(KEY_USER, activityId)),
                    "1",
                    String.valueOf(userId));
        } catch (DataAccessException e) {
            log.error("Redis 补偿失败 activityId={} userId={}，待对账任务修复", activityId, userId, e);
        }
    }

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

    public String createOrder(long userId, Activity activity) {
        return createOrder(userId, activity, null, null);
    }

    public String createOrder(long userId, Activity activity, String requestId, String ticket) {
        SeckillOrder order = new SeckillOrder();
        order.setOrderNo(genOrderNo());
        order.setUserId(userId);
        order.setActivityId(activity.getId());
        order.setAmount(activity.getSeckillPrice());
        order.setStatus(0);
        order.setRequestId(requestId);
        order.setTicket(ticket);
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
