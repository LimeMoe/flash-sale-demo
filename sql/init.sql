-- ==========================================================
-- 秒杀项目建表脚本  MySQL 8.0
-- 执行方式：mysql -uroot -p < sql/init.sql
-- ==========================================================

CREATE DATABASE IF NOT EXISTS seckill
    DEFAULT CHARACTER SET utf8mb4
    COLLATE utf8mb4_general_ci;

USE seckill;

DROP TABLE IF EXISTS t_seckill_order;
DROP TABLE IF EXISTS t_activity;

-- ----------------------------------------------------------
-- 活动表：一行 = 一场秒杀
-- ----------------------------------------------------------
CREATE TABLE t_activity (
    id              BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT '活动ID',
    goods_name      VARCHAR(128)    NOT NULL                COMMENT '商品名',
    price           DECIMAL(10, 2)  NOT NULL                COMMENT '原价',
    seckill_price   DECIMAL(10, 2)  NOT NULL                COMMENT '秒杀价',
    total_stock     INT             NOT NULL                COMMENT '总库存',
    available_stock INT             NOT NULL                COMMENT '可用库存',
    limit_per_user  INT             NOT NULL DEFAULT 1      COMMENT '每人限购件数',
    start_time      DATETIME        NOT NULL                COMMENT '开始时间',
    end_time        DATETIME        NOT NULL                COMMENT '结束时间',
    PRIMARY KEY (id),
    KEY idx_time (start_time, end_time)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COMMENT ='秒杀活动表';

-- ----------------------------------------------------------
-- 订单表
-- 注意 uk_user_activity：这是"一人一单"的最后一道防线。
-- 前面 Redis、Lua 都可能失效，但只要这条唯一索引还在，
-- 同一个用户就绝不可能插进两条订单。
-- ----------------------------------------------------------
CREATE TABLE t_seckill_order (
    id          BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT '主键',
    order_no    VARCHAR(32)     NOT NULL                COMMENT '订单号',
    user_id     BIGINT UNSIGNED NOT NULL                COMMENT '用户ID',
    activity_id BIGINT UNSIGNED NOT NULL                COMMENT '活动ID',
    amount      DECIMAL(10, 2)  NOT NULL                COMMENT '成交价',
    status      TINYINT         NOT NULL DEFAULT 0      COMMENT '0待支付 1已支付 2已取消',
    create_time DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    PRIMARY KEY (id),
    UNIQUE KEY uk_order_no (order_no),
    UNIQUE KEY uk_user_activity (user_id, activity_id),
    KEY idx_activity (activity_id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COMMENT ='秒杀订单表';

-- ----------------------------------------------------------
-- 测试数据：id=1 是压测用的主活动，库存 1000
-- ----------------------------------------------------------
INSERT INTO t_activity (goods_name, price, seckill_price, total_stock, available_stock, limit_per_user, start_time, end_time)
VALUES ('iPhone 17 Pro 256G', 8999.00, 4999.00, 1000, 1000, 1, NOW() - INTERVAL 1 HOUR, NOW() + INTERVAL 30 DAY);

INSERT INTO t_activity (goods_name, price, seckill_price, total_stock, available_stock, limit_per_user, start_time, end_time)
VALUES ('AirPods Pro 3', 1899.00, 999.00, 500, 500, 2, NOW() - INTERVAL 1 HOUR, NOW() + INTERVAL 30 DAY);

INSERT INTO t_activity (goods_name, price, seckill_price, total_stock, available_stock, limit_per_user, start_time, end_time)
VALUES ('MacBook Air M4', 8999.00, 6999.00, 200, 200, 1, NOW() + INTERVAL 1 DAY, NOW() + INTERVAL 30 DAY);

-- ----------------------------------------------------------
-- 一个小练习：建完之后自己跑一下这两句，看执行计划
--   EXPLAIN SELECT * FROM t_seckill_order WHERE user_id = 5 AND activity_id = 1;
--   SHOW INDEX FROM t_seckill_order;
-- 把 key 那一列拍到 README 里，面试问"你怎么设计索引"就有话说了。
-- ----------------------------------------------------------
