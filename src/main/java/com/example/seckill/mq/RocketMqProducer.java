package com.example.seckill.mq;

import com.example.seckill.config.SeckillProperties;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.LocalTransactionState;
import org.apache.rocketmq.client.producer.TransactionMQProducer;
import org.apache.rocketmq.client.producer.TransactionSendResult;
import org.apache.rocketmq.common.message.Message;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * RocketMQ 统一发送入口，包含普通/延迟消息 Producer 与事务消息 Producer。
 * 发送失败统一返回 false，由调用方按业务语义决定回滚或报错。
 */
@Component
public class RocketMqProducer {

    private static final Logger log = LoggerFactory.getLogger(RocketMqProducer.class);
    private static final String TAG_CREATE = "CREATE";
    private static final String TAG_CANCEL = "CANCEL";
    private static final String TAG_PAID = "PAID";

    private final SeckillProperties props;
    private final PayTransactionListener txListener;
    private final ObjectMapper om;

    private DefaultMQProducer producer;
    private TransactionMQProducer txProducer;
    private ExecutorService txCheckPool;
    private volatile boolean ready = false;

    public RocketMqProducer(SeckillProperties props, PayTransactionListener txListener, ObjectMapper om) {
        this.props = props;
        this.txListener = txListener;
        this.om = om;
    }

    @PostConstruct
    public void init() {
        SeckillProperties.Mq cfg = props.getMq();
        if (!cfg.isEnabled()) {
            log.info("RocketMQ 已通过配置关闭（seckill.mq.enabled=false），v4 与支付链路不可用");
            return;
        }
        try {
            producer = new DefaultMQProducer(cfg.getProducerGroup());
            producer.setNamesrvAddr(cfg.getNamesrv());
            producer.setSendMsgTimeout(3000);
            producer.setRetryTimesWhenSendFailed(2);
            producer.start();

            txCheckPool = Executors.newFixedThreadPool(2);
            txProducer = new TransactionMQProducer(cfg.getProducerGroup() + "-tx");
            txProducer.setNamesrvAddr(cfg.getNamesrv());
            // 回查线程池：Broker 回查本地事务状态时独立执行
            txProducer.setExecutorService(txCheckPool);
            txProducer.setTransactionListener(txListener);
            txProducer.start();

            ready = true;
            log.info("RocketMQ 已连接 namesrv={} producerGroup={}", cfg.getNamesrv(), cfg.getProducerGroup());
        } catch (Exception e) {
            ready = false;
            log.error("RocketMQ 启动失败（不影响 v1~v3，只影响 v4 和支付）：{}", e.getMessage());
        }
    }

    public boolean isReady() {
        return ready;
    }

    /** 削峰：发送异步落库消息，失败返回 false 供调用方回滚 */
    public boolean sendOrder(OrderMessage m) {
        if (!ready) {
            return false;
        }
        try {
            byte[] body = om.writeValueAsBytes(m);
            Message msg = new Message(props.getMq().getTopicOrder(), TAG_CREATE, body);
            // setKeys 仅建立 Broker 查询索引便于排查，不参与队列路由；如需按 userId 严格保序需配合 MessageQueueSelector
            msg.setKeys(String.valueOf(m.getUserId()));
            producer.send(msg);
            return true;
        } catch (Exception e) {
            log.error("下单消息发送失败 userId={} activityId={}", m.getUserId(), m.getActivityId(), e);
            return false;
        }
    }

    /** 延迟消息：按配置的 delayLevel 触发超时未支付订单检查 */
    public boolean sendDelayCancel(OrderPayload p) {
        if (!ready) {
            return false;
        }
        try {
            Message msg = new Message(props.getMq().getTopicOrderDelay(), TAG_CANCEL, om.writeValueAsBytes(p));
            msg.setKeys(p.getOrderNo());
            msg.setDelayTimeLevel(props.getMq().getDelayLevel());
            producer.send(msg);
            return true;
        } catch (Exception e) {
            log.error("延迟取消消息发送失败 orderNo={}", p.getOrderNo(), e);
            return false;
        }
    }

    /** 事务消息：返回 true 表示本地事务已提交且消息对积分消费组可见 */
    public boolean sendPaidTransaction(OrderPayload p) {
        if (!ready) {
            return false;
        }
        try {
            Message msg = new Message(props.getMq().getTopicOrderPaid(), TAG_PAID,
                    om.writeValueAsBytes(p));
            msg.setKeys(p.getOrderNo());
            // 第二个参数 arg 将原样传入 TransactionListener.executeLocalTransaction
            TransactionSendResult r = txProducer.sendMessageInTransaction(msg, p.getOrderNo());
            boolean committed = r != null
                    && r.getLocalTransactionState() == LocalTransactionState.COMMIT_MESSAGE;
            log.info("[事务消息] orderNo={} 发送结果={}", p.getOrderNo(), committed ? "COMMIT" : "未提交");
            return committed;
        } catch (Exception e) {
            log.error("事务消息发送失败 orderNo={}", p.getOrderNo(), e);
            return false;
        }
    }

    @PreDestroy
    public void destroy() {
        try {
            if (producer != null) {
                producer.shutdown();
            }
            if (txProducer != null) {
                txProducer.shutdown();
            }
            if (txCheckPool != null) {
                txCheckPool.shutdown();
            }
        } catch (Exception ignore) {
        }
    }
}
