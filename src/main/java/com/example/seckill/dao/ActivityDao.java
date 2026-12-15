package com.example.seckill.dao;

import com.example.seckill.entity.Activity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.util.List;

/**
 * 用 JdbcTemplate 而不是 MyBatis，原因有两个：
 *   1. 少一层依赖，你第一次跑不会因为版本冲突卡住；
 *   2. SQL 全写在这里，你正好顺便把 SQL 学一遍。
 */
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

    /** 只读库存，用于 v1 里演示"先读后写"的竞态 */
    public Integer findStock(long id) {
        List<Integer> list = jdbc.queryForList(
                "SELECT available_stock FROM t_activity WHERE id = ?", Integer.class, id);
        return list.isEmpty() ? null : list.get(0);
    }

    // ================== 下面三个方法，是整个项目最值得看的地方 ==================

    /**
     * 危险写法：把"我读到的值 - 1"写回去。
     * 两个线程都读到 100，都写 99 —— 卖了 2 件，库存只掉了 1 件。
     * 这就是 v1 会超卖的根本原因。
     */
    public int updateStockTo(long id, int newStock) {
        return jdbc.update("UPDATE t_activity SET available_stock = ? WHERE id = ?", newStock, id);
    }

    /**
     * 安全写法：判断和扣减在同一条 SQL 里完成。
     * MySQL 会对这一行加行锁，available_stock >= ? 这个条件在锁内求值，
     * 所以永远扣不穿。返回值是"实际影响行数"，0 就代表没扣成功。
     */
    public int deductStock(long id, int qty) {
        return jdbc.update(
                "UPDATE t_activity SET available_stock = available_stock - ? WHERE id = ? AND available_stock >= ?",
                qty, id, qty);
    }

    /** 补偿：订单创建失败时把库存加回去 */
    public int restoreStock(long id, int qty) {
        return jdbc.update("UPDATE t_activity SET available_stock = available_stock + ? WHERE id = ?", qty, id);
    }

    /** 把库存改回初始值，方便反复压测 */
    public int resetStock(long id) {
        return jdbc.update("UPDATE t_activity SET available_stock = total_stock WHERE id = ?", id);
    }
}
