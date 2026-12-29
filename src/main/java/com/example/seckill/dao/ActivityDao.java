package com.example.seckill.dao;

import com.example.seckill.entity.Activity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.util.List;

@Repository
public class ActivityDao {

    private static final RowMapper<Activity> ROW = (rs, i) -> {
        Activity a = new Activity();
        a.setId(rs.getLong("id"));
        a.setGoodsName(rs.getString("goods_name"));
        a.setPrice(rs.getBigDecimal("price"));
        a.setSeckillPrice(rs.getBigDecimal("seckill_price"));
        a.setTotalStock(rs.getInt("total_stock"));
        a.setAvailableStock(rs.getInt("available_stock"));
        a.setLimitPerUser(rs.getInt("limit_per_user"));
        a.setStartTime(rs.getTimestamp("start_time").toLocalDateTime());
        a.setEndTime(rs.getTimestamp("end_time").toLocalDateTime());
        return a;
    };

    private final JdbcTemplate jdbc;

    public ActivityDao(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public Activity findById(long id) {
        List<Activity> list = jdbc.query("SELECT * FROM t_activity WHERE id = ?", ROW, id);
        return list.isEmpty() ? null : list.get(0);
    }

    public List<Activity> listAll() {
        return jdbc.query("SELECT * FROM t_activity ORDER BY id", ROW);
    }

    public Integer findStock(long id) {
        List<Integer> list = jdbc.queryForList(
                "SELECT available_stock FROM t_activity WHERE id = ?", Integer.class, id);
        return list.isEmpty() ? null : list.get(0);
    }

    /** 无并发保护的覆盖写，仅用于 v1 复现超卖问题 */
    public int updateStockTo(long id, int newStock) {
        return jdbc.update("UPDATE t_activity SET available_stock = ? WHERE id = ?", newStock, id);
    }

    /** 条件更新扣减库存，利用行锁保证 available_stock 不会扣为负数 */
    public int deductStock(long id, int qty) {
        return jdbc.update(
                "UPDATE t_activity SET available_stock = available_stock - ? WHERE id = ? AND available_stock >= ?",
                qty, id, qty);
    }

    public int restoreStock(long id, int qty) {
        return jdbc.update(
                "UPDATE t_activity SET available_stock = available_stock + ? WHERE id = ?", qty, id);
    }

    public int resetStock(long id) {
        return jdbc.update("UPDATE t_activity SET available_stock = total_stock WHERE id = ?", id);
    }
}
