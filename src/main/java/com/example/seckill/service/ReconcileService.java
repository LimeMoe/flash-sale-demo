package com.example.seckill.service;

import com.example.seckill.dao.ActivityDao;
import com.example.seckill.dao.OrderDao;
import com.example.seckill.config.SeckillProperties;
import com.example.seckill.entity.Activity;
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
 * 对账：定时核对 Redis、MySQL、订单表三方的数据是否一致。
 *
 * 为什么必须有这个东西？
 * 因为 Redis 扣减和 MySQL 落库**不在同一个事务里**，这是所有秒杀系统的固有问题。
 * 中途任何一步失败——进程被 kill、MySQL 主从切换、网络抖动——都会留下一笔对不上的账：
 *   · Redis 说卖完了，MySQL 里订单数却少了 3 单（Redis 多扣了）
 *   · MySQL 里有订单，Redis 的已购名单里却没有这个人（Redis 漏记了）
 * 这些差异如果没人管，用户会收到「恭喜你抢到了」然后查不到订单 —— 这是能把公司送上热搜的事故。
 *
 * 对账的定位是**兜底**，不是主流程。它只有在主流程出错时才有用，
 * 而它的价值恰恰在于：出错了你能第一时间知道，而不是等用户投诉。
 */
@Service
public class ReconcileService {

    private static final Logger log = LoggerFactory.getLogger(ReconcileService.class);

    private final SeckillService seckillService;
    private final ActivityDao activityDao;
    private final OrderDao orderDao;
    private final StringRedisTemplate redis;
    private final SeckillProperties props;

    public ReconcileService(SeckillService seckillService,
                            ActivityDao activityDao,
                            OrderDao orderDao,
                            StringRedisTemplate redis,
                            SeckillProperties props) {
        this.seckillService = seckillService;
        this.activityDao = activityDao;
        this.orderDao = orderDao;
        this.redis = redis;
        this.props = props;
    }

    /**
     * 对账。
     *
     * @param fix true = 发现不一致就按「以 MySQL 为准」修复 Redis
     */
    public Map<String, Object> reconcile(long activityId, boolean fix) {
        Activity a = activityDao.findById(activityId);
        if (a == null) {
            throw new com.example.seckill.exception.BizException(4006, "活动不存在");
        }

        int totalStock = a.getTotalStock();
        Integer dbStock = activityDao.findStock(activityId);
        int orderCount = orderDao.countByActivity(activityId);

        int redisStock;
        Set<Long> redisUsers = new LinkedHashSet<>();
        List<String> problems = new ArrayList<>();
        try {
            String v = redis.opsForValue().get(String.format(SeckillService.KEY_STOCK, activityId));
            redisStock = v == null ? -1 : Integer.parseInt(v);

            Map<Object, Object> hash = redis.opsForHash().entries(String.format(SeckillService.KEY_USER, activityId));
            for (Object k : hash.keySet()) {
                try {
                    redisUsers.add(Long.parseLong(String.valueOf(k)));
                } catch (NumberFormatException ignored) {
                    // 脏数据，跳过
                }
            }
        } catch (DataAccessException e) {
            Map<String, Object> err = new LinkedHashMap<>();
            err.put("activityId", activityId);
            err.put("error", "Redis 不可用，无法对账");
            log.warn("对账时 Redis 不可用 activityId={}", activityId);
            return err;
        }

        Set<Long> dbUsers = new LinkedHashSet<>(orderDao.listUserIds(activityId));

        // 校验 1：库存账 —— 剩余 + 已卖 应该正好等于总量
        if (dbStock == null || dbStock + orderCount != totalStock) {
            problems.add("库存不平：剩余 " + dbStock + " + 已卖 " + orderCount
                    + " = " + ((dbStock == null ? 0 : dbStock) + orderCount) + "，应为 " + totalStock);
        }

        // 校验 2：Redis 库存和 MySQL 库存应该一致（压测进行中时会有短暂差异，属正常）
        if (redisStock < 0) {
            problems.add("Redis 里没有库存 key（Redis 被清空或重启丢了数据），活动会一直返回「未预热」");
        } else if (redisStock != (dbStock == null ? 0 : dbStock)) {
            problems.add("Redis 库存 " + redisStock + " ≠ MySQL 库存 " + dbStock);
        }

        // 校验 3：Redis 已购名单 vs 订单表 —— 这是最能暴露「漏单」的一项
        Set<Long> paidInRedisNoOrder = new LinkedHashSet<>(redisUsers);
        paidInRedisNoOrder.removeAll(dbUsers);
        Set<Long> orderButNotInRedis = new LinkedHashSet<>(dbUsers);
        orderButNotInRedis.removeAll(redisUsers);

        if (!paidInRedisNoOrder.isEmpty()) {
            problems.add("Redis 记了已购但数据库没有订单（漏单）" + paidInRedisNoOrder.size()
                    + " 人：" + head(paidInRedisNoOrder));
        }
        if (!orderButNotInRedis.isEmpty()) {
            problems.add("数据库有订单但 Redis 没记已购（可能发生在降级期间）" + orderButNotInRedis.size()
                    + " 人：" + head(orderButNotInRedis));
        }

        Map<String, Object> m = new LinkedHashMap<>();
        m.put("activityId", activityId);
        m.put("totalStock", totalStock);
        m.put("dbStock", dbStock);
        m.put("orderCount", orderCount);
        m.put("redisStock", redisStock);
        m.put("redisUserCount", redisUsers.size());
        m.put("dbUserCount", dbUsers.size());
        m.put("problems", problems);
        m.put("balanced", problems.isEmpty());

        if (fix && !problems.isEmpty()) {
            List<String> fixed = new ArrayList<>();
            // 原则：以 MySQL 为准。因为订单是最终要和用户对账的东西，Redis 只是过程状态
            if (dbStock != null && redisStock != dbStock) {
                redis.opsForValue().set(String.format(SeckillService.KEY_STOCK, activityId), String.valueOf(dbStock));
                fixed.add(redisStock < 0
                        ? "Redis 里没有库存 key（重启丢数据），已按 MySQL 重建为 " + dbStock
                        : "Redis 库存已修正为 " + dbStock);
            }
            if (!paidInRedisNoOrder.isEmpty()) {
                Object[] fields = paidInRedisNoOrder.stream().map(String::valueOf).toArray();
                redis.opsForHash().delete(String.format(SeckillService.KEY_USER, activityId), fields);
                fixed.add("已清理 " + paidInRedisNoOrder.size() + " 条无订单的已购记录");
            }
            // 反向也要补：降级期间用户在 MySQL 买了单，Redis 不知道他买过，
            // 恢复后他能再买一次 —— 必须把订单表里的用户回填进 Redis
            if (!orderButNotInRedis.isEmpty()) {
                Map<String, String> backfill = new LinkedHashMap<>();
                for (Long uid : orderButNotInRedis) {
                    backfill.put(String.valueOf(uid), "REPAIRED");
                }
                redis.opsForHash().putAll(String.format(SeckillService.KEY_USER, activityId), backfill);
                fixed.add("已把 " + orderButNotInRedis.size() + " 个降级期间下单的用户回填进 Redis");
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

    /**
     * 定时对账。默认只发现不修复 —— 自动修正在压测进行中会把数据改坏。
     * 生产上的做法是：定时对账只告警（发到群里/监控），人工确认后再执行修复脚本。
     */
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
