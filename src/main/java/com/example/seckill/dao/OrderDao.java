package com.example.seckill.dao;

import com.example.seckill.entity.SeckillOrder;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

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
        o.setRequestId(rs.getString("request_id"));
        o.setTicket(rs.getString("ticket"));
        o.setCreateTime(rs.getTimestamp("create_time").toLocalDateTime());
        return o;
    };

    private final JdbcTemplate jdbc;

    public OrderDao(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public void insert(SeckillOrder o) {
        jdbc.update(
                "INSERT INTO t_seckill_order(order_no, user_id, activity_id, amount, status, request_id, ticket) "
                        + "VALUES (?, ?, ?, ?, 0, ?, ?)",
                o.getOrderNo(), o.getUserId(), o.getActivityId(), o.getAmount(),
                o.getRequestId(), o.getTicket());
    }

    public SeckillOrder findByOrderNo(String orderNo) {
        List<SeckillOrder> list = jdbc.query(
                "SELECT * FROM t_seckill_order WHERE order_no = ?", ROW, orderNo);
        return list.isEmpty() ? null : list.get(0);
    }

    public SeckillOrder findByTicket(String ticket) {
        if (ticket == null || ticket.isBlank()) {
            return null;
        }
        List<SeckillOrder> list = jdbc.query(
                "SELECT * FROM t_seckill_order WHERE ticket = ?", ROW, ticket);
        return list.isEmpty() ? null : list.get(0);
    }

    /** 统计有效订单数（待支付 0 + 已支付 1），排除已取消订单（2） */
    public int countByActivity(long activityId) {
        Integer n = jdbc.queryForObject(
                "SELECT COUNT(*) FROM t_seckill_order WHERE activity_id = ? AND status IN (0, 1)",
                Integer.class, activityId);
        return n == null ? 0 : n;
    }

    public int deleteByActivity(long activityId) {
        return jdbc.update("DELETE FROM t_seckill_order WHERE activity_id = ?", activityId);
    }

    /** 条件更新实现支付状态乐观锁：仅待支付(0)可流转至已支付(1) */
    public boolean markPaid(String orderNo) {
        return jdbc.update(
                "UPDATE t_seckill_order SET status = 1 WHERE order_no = ? AND status = 0",
                orderNo) > 0;
    }

    /** 条件更新实现取消状态乐观锁：仅待支付(0)可流转至已取消(2) */
    public boolean cancel(String orderNo) {
        return jdbc.update(
                "UPDATE t_seckill_order SET status = 2 WHERE order_no = ? AND status = 0",
                orderNo) > 0;
    }

    public int countPaid(long activityId) {
        Integer n = jdbc.queryForObject(
                "SELECT COUNT(*) FROM t_seckill_order WHERE activity_id = ? AND status = 1",
                Integer.class, activityId);
        return n == null ? 0 : n;
    }

    /** 有效订单的用户 ID 列表（排除已取消订单） */
    public List<Long> listUserIds(long activityId) {
        return jdbc.queryForList(
                "SELECT DISTINCT user_id FROM t_seckill_order WHERE activity_id = ? AND status IN (0, 1)",
                Long.class, activityId);
    }

    /** 有效订单中每个用户的购买件数，供对账与数值型回填使用 */
    public Map<Long, Integer> listActiveUserCounts(long activityId) {
        Map<Long, Integer> counts = new LinkedHashMap<>();
        jdbc.query(
                "SELECT user_id, COUNT(*) AS cnt FROM t_seckill_order "
                        + "WHERE activity_id = ? AND status IN (0, 1) GROUP BY user_id",
                rs -> {
                    counts.put(rs.getLong("user_id"), rs.getInt("cnt"));
                },
                activityId);
        return counts;
    }
}
