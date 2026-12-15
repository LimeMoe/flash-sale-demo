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
 * 消费「支付成功消息」：给用户加积分。
 *
 * <p>这条消息是**事务消息**投递的 —— 上游保证「订单改成了已支付」和「这条消息能被消费」
 * 要么都发生、要么都不发生。所以这里可以放心地加积分，不用考虑「钱没付但积分到了」。
 *
 * <p>但是！事务消息保证的是「至少一次」，不是「恰好一次」。
 * 网络重发、消费者重启都会导致同一条消息被消费两次，
 * 所以真正要防重复消费的地方在 {@link MqOrderService#handlePaid} 里（用订单号去重）。
 */
@Component
public class PointsConsumer {

    private static final Logger log = LoggerFactory.getLogger(PointsConsumer.class);
    private static final String GROUP = "GID_seckill_points";

    private final SeckillProperties props;
    private final ObjectMapper om;
    private final MqOrderService mqOrderService;

    private DefaultMQPushConsumer consumer;

    public PointsConsumer(SeckillProperties props, ObjectMapper om, MqOrderService mqOrderService) {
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
            consumer.subscribe(cfg.getTopicOrderPaid(), "*");
        } catch (Exception e) {
            log.error("订阅 {} 失败", cfg.getTopicOrderPaid(), e);
            return;
        }
        consumer.registerMessageListener((MessageListenerConcurrently) (msgs, ctx) -> {
            for (MessageExt m : msgs) {
                try {
                    mqOrderService.handlePaid(om.readValue(m.getBody(), OrderPayload.class));
                } catch (Exception e) {
                    log.error("积分消息处理失败 msgId={}", m.getMsgId(), e);
                    return ConsumeConcurrentlyStatus.RECONSUME_LATER;
                }
            }
            return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
        });
        try {
            consumer.start();
            log.info("积分消费者已启动 topic={}", cfg.getTopicOrderPaid());
        } catch (Exception e) {
            log.warn("积分消费者启动失败: {}", e.getMessage());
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
