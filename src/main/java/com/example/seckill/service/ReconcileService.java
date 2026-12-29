package com.example.seckill.service;

import com.example.seckill.config.SeckillProperties;
import com.example.seckill.dao.ActivityDao;
import com.example.seckill.dao.OrderDao;
import com.example.seckill.entity.Activity;
import com.example.seckill.exception.BizException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Redis 库存 / MySQL 库存 / 有效订单表三方对账服务。
 * 修复时以 MySQL 有效订单（status IN (0, 1)）为准重建 Redis，回填数值型购买计数。
 */
@Service
public class ReconcileService {

    private static final Logger log = LoggerFactory.getLogger(ReconcileService.class);

    private final ActivityDao activityDao;
    private final OrderDao orderDao;
    private final StringRedisTemplate redis;
    private final SeckillProperties props;

    public ReconcileService(ActivityDao activityDao,
                            OrderDao orderDao,
                            StringRedisTemplate redis,
                            SeckillProperties props) {
        this.activityDao = activityDao;
        this.orderDao = orderDao;
        this.redis = redis;
        this.props = props;
    }

    public Map<String, Object> reconcile(long activityId, boolean fix) {
        Activity a = activityDao.findById(activityId);
        if (a == null) {
            throw new BizException(4006, "活动不存在");
        }

        int totalStock = a.getTotalStock();
        Integer dbStock = activityDao.findStock(activityId);
        int activeOrderCount = orderDao.countByActivity(activityId);
        Map<Long, Integer> dbUserCounts = orderDao.listActiveUserCounts(activityId);

        int redisStock;
        Map<Long, Integer> redisUserCounts = new LinkedHashMap<>();
        boolean hasCorruptUserEntry = false;
        List<String> problems = new ArrayList<>();
        try {
            String v = redis.opsForValue().get(String.format(SeckillService.KEY_STOCK, activityId));
            redisStock = v == null ? -1 : Integer.parseInt(v);

            Map<Object, Object> hash = redis.opsForHash().entries(String.format(SeckillService.KEY_USER, activityId));
            for (Map.Entry<Object, Object> entry : hash.entrySet()) {
                try {
                    long uid = Long.parseLong(String.valueOf(entry.getKey()));
                    int cnt = Integer.parseInt(String.valueOf(entry.getValue()));
                    if (cnt > 0) {
                        redisUserCounts.put(uid, cnt);
                    } else {
                        hasCorruptUserEntry = true;
                        problems.add("Redis 用户已购计数异常（<=0）userId=" + uid + " value=" + entry.getValue());
                    }
                } catch (NumberFormatException e) {
                    hasCorruptUserEntry = true;
                    problems.add("Redis 用户已购记录格式非法 key=" + entry.getKey() + " value=" + entry.getValue());
                }
            }
        } catch (DataAccessException e) {
            Map<String, Object> err = new LinkedHashMap<>();
            err.put("activityId", activityId);
            err.put("error", "Redis 不可用，无法对账");
            log.warn("对账时 Redis 不可用 activityId={}", activityId);
            return err;
        }

        Set<Long> redisUsers = redisUserCounts.keySet();
        Set<Long> dbUsers = dbUserCounts.keySet();

        if (dbStock == null || dbStock + activeOrderCount != totalStock) {
            problems.add("库存不平：剩余 " + dbStock + " + 有效订单 " + activeOrderCount
                    + " = " + ((dbStock == null ? 0 : dbStock) + activeOrderCount) + "，应为 " + totalStock);
        }

        if (redisStock < 0) {
            problems.add("Redis 缺少库存 key，活动将返回未预热");
        } else if (redisStock != (dbStock == null ? 0 : dbStock)) {
            problems.add("Redis 库存 " + redisStock + " ≠ MySQL 库存 " + dbStock);
        }

        Set<Long> paidInRedisNoOrder = new LinkedHashSet<>(redisUsers);
        paidInRedisNoOrder.removeAll(dbUsers);
        Set<Long> orderButNotInRedis = new LinkedHashSet<>(dbUsers);
        orderButNotInRedis.removeAll(redisUsers);

        List<Long> countMismatchUsers = new ArrayList<>();
        for (Map.Entry<Long, Integer> e : dbUserCounts.entrySet()) {
            Integer rc = redisUserCounts.get(e.getKey());
            if (rc != null && !rc.equals(e.getValue())) {
                countMismatchUsers.add(e.getKey());
            }
        }

        if (!paidInRedisNoOrder.isEmpty()) {
            problems.add("Redis 已购但 DB 无有效订单 " + paidInRedisNoOrder.size() + " 人：" + head(paidInRedisNoOrder));
        }
        if (!orderButNotInRedis.isEmpty()) {
            problems.add("DB 有有效订单但 Redis 缺失 " + orderButNotInRedis.size() + " 人：" + head(orderButNotInRedis));
        }
        if (!countMismatchUsers.isEmpty()) {
            problems.add("Redis 与 DB 已购计数不一致 " + countMismatchUsers.size() + " 人：" + head(new LinkedHashSet<>(countMismatchUsers)));
        }

        Map<String, Object> m = new LinkedHashMap<>();
        m.put("activityId", activityId);
        m.put("totalStock", totalStock);
        m.put("dbStock", dbStock);
        m.put("orderCount", activeOrderCount);
        m.put("redisStock", redisStock);
        m.put("redisUserCount", redisUsers.size());
        m.put("dbUserCount", dbUsers.size());
        m.put("problems", problems);
        m.put("balanced", problems.isEmpty());

        if (fix && !problems.isEmpty()) {
            List<String> fixed = new ArrayList<>();
            String stockKey = String.format(SeckillService.KEY_STOCK, activityId);
            String userKey = String.format(SeckillService.KEY_USER, activityId);

            if (dbStock != null && redisStock != dbStock) {
                redis.opsForValue().set(stockKey, String.valueOf(dbStock));
                fixed.add(redisStock < 0
                        ? "已按 MySQL 重建 Redis 库存为 " + dbStock
                        : "Redis 库存已修正为 " + dbStock);
            }

            // 以 DB 有效订单的真实计数重建不一致项，确保 seckill.lua 的 tonumber() 始终解析为整数
            if (hasCorruptUserEntry || !paidInRedisNoOrder.isEmpty() || !orderButNotInRedis.isEmpty() || !countMismatchUsers.isEmpty()) {
                redis.delete(userKey);
                if (!dbUserCounts.isEmpty()) {
                    Map<String, String> backfill = new LinkedHashMap<>();
                    for (Map.Entry<Long, Integer> e : dbUserCounts.entrySet()) {
                        backfill.put(String.valueOf(e.getKey()), String.valueOf(e.getValue()));
                    }
                    redis.opsForHash().putAll(userKey, backfill);
                }
                fixed.add("已按 MySQL 有效订单重建 Redis 已购计数（" + dbUserCounts.size() + " 人）");
            }

            m.put("fixed", fixed);
            log.warn("对账修复 activityId={} 动作={}", activityId, fixed);
        } else if (!problems.isEmpty()) {
            log.warn("对账发现不一致 activityId={} 问题={}", activityId, problems);
        }

        return m;
    }

    private String head(Set<Long> set) {
        List<Long> list = new ArrayList<>(set);
        int n = Math.min(5, list.size());
        return list.subList(0, n).toString() + (list.size() > n ? " ..." : "");
    }

    /** 定时对账默认仅检测告警，避免在压测/流量高峰期间误改过程状态 */
    @Scheduled(fixedDelayString = "${seckill.reconcile.interval-ms:60000}")
    public void scheduledReconcile() {
        if (!props.getReconcile().isEnabled()) {
            return;
        }
        for (Activity a : activityDao.listAll()) {
            try {
                Map<String, Object> r = reconcile(a.getId(), props.getReconcile().isAutoFix());
                if (Boolean.FALSE.equals(r.get("balanced"))) {
                    log.warn("定时对账发现不一致 activityId={} problems={}", a.getId(), r.get("problems"));
                }
            } catch (Exception e) {
                log.warn("定时对账异常 activityId={}", a.getId(), e);
            }
        }
    }
}
