package com.example.seckill.dao;

import com.example.seckill.entity.SeckillOrder;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.util.List;

@Repository
public class OrderDao {

    private static final RowMapper<SeckillOrder> ROW = (rs, i) -> {
        SeckillOrder o = new SeckillOrder();
        o.setId(rs.getLong("id"));
        o.setOrderNo(rs.getString("order_no"));
        o.setUserId(rs.getLong("user_id"));
        o.setActivityId(rs.getLong("activity_id"));
        o.setAmount(rs.getBigDecimal("amount"));
        o.setStatus(rs.getInt("status"));
        o.setCreateTime(rs.getTimestamp("create_time").toLocalDateTime());
        return o;
    };

    private final JdbcTemplate jdbc;

    public OrderDao(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public void insert(SeckillOrder o) {
        jdbc.update("INSERT INTO t_seckill_order(order_no, user_id, activity_id, amount, status) VALUES (?, ?, ?, ?, 0)",
                o.getOrderNo(), o.getUserId(), o.getActivityId(), o.getAmount());
    }

    public SeckillOrder findByOrderNo(String orderNo) {
        List<SeckillOrder> list = jdbc.query("SELECT * FROM t_seckill_order WHERE order_no = ?", ROW, orderNo);
        return list.isEmpty() ? null : list.get(0);
    }

    /** 压测结束后用它统计"到底卖出去了多少单" */
    public int countByActivity(long activityId) {
        Integer n = jdbc.queryForObject(
                "SELECT COUNT(*) FROM t_seckill_order WHERE activity_id = ?", Integer.class, activityId);
        return n == null ? 0 : n;
    }

    /** 反复压测前清空这一场的订单 */
    public int deleteByActivity(long activityId) {
        return jdbc.update("DELETE FROM t_seckill_order WHERE activity_id = ?", activityId);
    }

    /**
     * 支付：把「待支付(0)」改成「已支付(1)」。
     * <p>
     * WHERE 里带 status = 0 是故意的 —— 这就是乐观锁：
     * 两个人同时点支付，只有一个能把 0 改成 1，另一个 update 影响 0 行。
     * 幂等性靠这一行 SQL 解决，不需要再写业务判断。
     *
     * @return true 表示这次真的改了状态（第一次支付）
     */
    public boolean markPaid(String orderNo) {
        return jdbc.update(
                "UPDATE t_seckill_order SET status = 1 WHERE order_no = ? AND status = 0", orderNo) > 0;
    }

    /**
     * 取消：把「待支付(0)」改成「已取消(2)」。
     *
     * @return true 表示这次真的取消了 —— 只有 true 才需要回滚库存和 Redis。
     *         如果订单已经支付 / 已经被取消，这里返回 false，库存不会被重复回滚。
     */
    public boolean cancel(String orderNo) {
        return jdbc.update(
                "UPDATE t_seckill_order SET status = 2 WHERE order_no = ? AND status = 0", orderNo) > 0;
    }

    /** 已支付订单数（演示统计用） */
    public int countPaid(long activityId) {
        Integer n = jdbc.queryForObject(
                "SELECT COUNT(*) FROM t_seckill_order WHERE activity_id = ? AND status = 1",
                Integer.class, activityId);
        return n == null ? 0 : n;
    }

    /**
     * 这一场所有下过单的 userId。对账任务要用它和 Redis 里的已购名单做差集，
     * 差出来的那部分就是「漏单」或者「Redis 多记了」。
     */
    public List<Long> listUserIds(long activityId) {
        return jdbc.queryForList(
                "SELECT user_id FROM t_seckill_order WHERE activity_id = ?", Long.class, activityId);
    }
}
