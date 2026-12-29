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
 * RocketMQ 延迟消息消费者：到期回查订单状态，仍为待支付则执行关单并回滚库存。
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
