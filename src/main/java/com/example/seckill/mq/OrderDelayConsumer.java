package com.example.seckill.mq;

import com.example.seckill.config.SeckillProperties;
import com.example.seckill.service.MqOrderService;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.client.consumer.listener.MessageListenerConcurrently;
import org.apache.rocketmq.common.message.MessageExt;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * 消费「延迟消息」：订单超时未支付就自动取消。
 *
 * <h3>为什么用延迟消息，而不是定时任务扫表</h3>
 * 定时扫表（每分钟 SELECT * FROM t_order WHERE status=0 AND create_time < now-15m）：
 * <ul>
 *   <li>订单表几千万行，这个查询会越来越慢，还要加索引、分页、限流</li>
 *   <li>每秒都在扫，99% 的行都是「还没到时间」的白扫</li>
 *   <li>取消时间精度取决于扫描周期（1 分钟粒度）</li>
 * </ul>
 * 延迟消息把「什么时候该检查」交给 MQ 保管，到点精确投递一条，
 * 只有真的需要处理的订单才产生一次数据库操作。
 *
 * <p>RocketMQ 原版只有 18 个固定等级（1s/5s/10s/30s/1m/2m/.../2h），
 * 5.x 支持任意时间。这里用等级，是因为兼容性最好、面试也最常问。
 */
@Component
public class OrderDelayConsumer {

    private static final Logger log = LoggerFactory.getLogger(OrderDelayConsumer.class);
    private static final String GROUP = "GID_seckill_order_delay";

    private final SeckillProperties props;
    private final ObjectMapper om;
    private final MqOrderService mqOrderService;

    private DefaultMQPushConsumer consumer;

    public OrderDelayConsumer(SeckillProperties props, ObjectMapper om, MqOrderService mqOrderService) {
        this.props = props;
        this.om = om;
        this.mqOrderService = mqOrderService;
    }

    @PostConstruct
    public void start() {
        SeckillProperties.Mq cfg = props.getMq();
        if (!cfg.isEnabled()) {
            return;
        }
        consumer = new DefaultMQPushConsumer(GROUP);
        consumer.setNamesrvAddr(cfg.getNamesrv());
        consumer.setConsumeThreadMin(1);
        consumer.setConsumeThreadMax(2);
        try {
            consumer.subscribe(cfg.getTopicOrderDelay(), "*");
        } catch (Exception e) {
            log.error("订阅 {} 失败", cfg.getTopicOrderDelay(), e);
            return;
        }
        consumer.registerMessageListener((MessageListenerConcurrently) (msgs, ctx) -> {
            for (MessageExt m : msgs) {
                try {
                    mqOrderService.handleDelayCancel(om.readValue(m.getBody(), OrderPayload.class));
                } catch (Exception e) {
                    log.error("延迟取消失败 msgId={}", m.getMsgId(), e);
                    return ConsumeConcurrentlyStatus.RECONSUME_LATER;
                }
            }
            return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
        });
        try {
            consumer.start();
            log.info("RocketMQ 延迟消费者已启动 topic={} delayLevel={}",
                    cfg.getTopicOrderDelay(), cfg.getDelayLevel());
        } catch (Exception e) {
            log.warn("延迟消费者启动失败: {}", e.getMessage());
            consumer = null;
        }
    }

    @PreDestroy
    public void stop() {
        if (consumer != null) {
            consumer.shutdown();
        }
    }
}
