package com.example.seckill.mq;

import com.example.seckill.config.SeckillProperties;
import com.example.seckill.dao.OrderDao;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.rocketmq.client.producer.LocalTransactionState;
import org.apache.rocketmq.client.producer.TransactionListener;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.common.message.MessageExt;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * RocketMQ 事务消息监听器：执行支付状态更新的本地事务，并响应 Broker 回查。
 */
@Component
public class PayTransactionListener implements TransactionListener {

    private static final Logger log = LoggerFactory.getLogger(PayTransactionListener.class);

    private final OrderDao orderDao;
    private final ObjectMapper om;

    public PayTransactionListener(OrderDao orderDao, ObjectMapper om) {
        this.orderDao = orderDao;
        this.om = om;
    }

    /**
     * 执行本地事务。arg 就是 sendMessageInTransaction 传进来的 orderNo。
     */
    @Override
    public LocalTransactionState executeLocalTransaction(Message msg, Object arg) {
        String orderNo = String.valueOf(arg);
        try {
            // 条件更新：只有「待支付」才能改成「已支付」，天然幂等
            boolean ok = orderDao.markPaid(orderNo);
            if (ok) {
                log.info("[事务消息] 本地事务提交：订单 {} 已支付", orderNo);
                return LocalTransactionState.COMMIT_MESSAGE;
            }
            // 没改成：要么已支付过，要么已取消。支付过就提交（保证积分能到账），取消了就回滚
            var order = orderDao.findByOrderNo(orderNo);
            if (order != null && order.getStatus() == 1) {
                log.info("[事务消息] 订单 {} 之前已支付，本次提交（消费端自己幂等）", orderNo);
                return LocalTransactionState.COMMIT_MESSAGE;
            }
            log.warn("[事务消息] 订单 {} 状态不允许支付，回滚", orderNo);
            return LocalTransactionState.ROLLBACK_MESSAGE;
        } catch (Exception e) {
            // 异常时返回 UNKNOW，等待 Broker 主动回查数据库最终状态
            log.error("[事务消息] 本地事务异常，等 Broker 回查 orderNo={}", orderNo, e);
            return LocalTransactionState.UNKNOW;
        }
    }

    /** Broker 回查：以数据库订单最终状态为准决定提交或回滚 */
    @Override
    public LocalTransactionState checkLocalTransaction(MessageExt msg) {
        try {
            OrderPayload p = om.readValue(msg.getBody(), OrderPayload.class);
            var order = orderDao.findByOrderNo(p.getOrderNo());
            if (order == null) {
                return LocalTransactionState.ROLLBACK_MESSAGE;
            }
            if (order.getStatus() == 1) {
                log.info("[事务消息] 回查：订单 {} 已支付，提交", p.getOrderNo());
                return LocalTransactionState.COMMIT_MESSAGE;
            }
            if (order.getStatus() == 2) {
                return LocalTransactionState.ROLLBACK_MESSAGE;
            }
            // 还是待支付：说明本地事务确实没成功
            return LocalTransactionState.ROLLBACK_MESSAGE;
        } catch (Exception e) {
            log.error("[事务消息] 回查异常", e);
            return LocalTransactionState.UNKNOW;
        }
    }
}
