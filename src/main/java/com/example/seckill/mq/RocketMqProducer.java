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
 * 所有 RocketMQ 发送动作的统一入口。
 * <p>
 * 里面挂了两个 Producer：
 * <ul>
 *   <li>{@link DefaultMQProducer} —— 普通消息（下单削峰、延迟取消）</li>
 *   <li>{@link TransactionMQProducer} —— 事务消息（支付加积分）</li>
 * </ul>
 * 发送失败统一返回 false，由调用方决定是「降级同步处理」还是「直接报错」——
 * 注意这是业务决策，不该藏在工具类里。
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
            // 回查线程池：Broker 来回查时用它执行，别让它堵住主线程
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

    /**
     * 削峰：发一条「去落库」的消息。发失败返回 false，调用方可以选择降级成同步落库。
     */
    public boolean sendOrder(OrderMessage m) {
        if (!ready) {
            return false;
        }
        try {
            byte[] body = om.writeValueAsBytes(m);
            Message msg = new Message(props.getMq().getTopicOrder(), TAG_CREATE, body);
            // 用 userId 当 key：同一用户的消息进同一个队列，保证顺序（虽然秒杀场景不强依赖）
            msg.setKeys(String.valueOf(m.getUserId()));
            producer.send(msg);
            return true;
        } catch (Exception e) {
            log.error("下单消息发送失败 userId={} activityId={}", m.getUserId(), m.getActivityId(), e);
            return false;
        }
    }

    /**
     * 延迟消息：订单落库后发一条「5 秒后检查它付没付」。
     * <p>
     * 延迟等级在 yml 里配（seckill.mq.delay-level）。生产上这个值 = 订单超时时长。
     */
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

    /**
     * 事务消息：支付。返回 true 表示「本地事务已提交且消息对消费者可见」。
     */
    public boolean sendPaidTransaction(OrderPayload p) {
        if (!ready) {
            return false;
        }
        try {
            Message msg = new Message(props.getMq().getTopicOrderPaid(), TAG_PAID,
                    om.writeValueAsBytes(p));
            msg.setKeys(p.getOrderNo());
            // 第二个参数 arg 会原样传给 TransactionListener.executeLocalTransaction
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
