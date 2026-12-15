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
 * 事务消息的「本地事务」+「回查」。
 *
 * <h3>它解决什么问题</h3>
 * 「支付成功后给用户加积分」有两件事：① 把订单改成已支付（本地库）② 发消息通知积分服务。
 * 如果先改库再发消息，发消息失败 → 钱付了没积分；
 * 如果先发消息再改库，改库失败 → 有积分没付钱。
 * 事务消息把这两件事变成一个「要么都成，要么都不成」的协议。
 *
 * <h3>流程（面试要能画出来）</h3>
 * 1. Producer 先给 Broker 发一条「半消息」（此时消费者看不到）
 * 2. Broker 回 ACK 后，执行 {@link #executeLocalTransaction}（这里 = 改订单状态）
 * 3. 返回 COMMIT → Broker 才把消息变成可见，消费者才能消费
 *    返回 ROLLBACK → Broker 直接丢弃
 * 4. 如果第 2 步进程挂了 / 超时没返回，Broker 会**主动回查** {@link #checkLocalTransaction}，
 *    问「这笔到底成没成」，最多回查 15 次。这就是「最终一致」的兜底。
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
            // 这里必须返回 UNKNOW，让 Broker 来回查 —— 返回 ROLLBACK 就永远丢了
            log.error("[事务消息] 本地事务异常，等 Broker 回查 orderNo={}", orderNo, e);
            return LocalTransactionState.UNKNOW;
        }
    }

    /**
     * Broker 回查：进程重启 / 网络断开导致上一步没返回时，Broker 会来问「成了吗」。
     * <p>
     * 这里查的是数据库里的**最终状态**，而不是内存里的变量 —— 这正是它能兜底的原因。
     */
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
