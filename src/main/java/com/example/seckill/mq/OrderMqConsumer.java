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
 * RocketMQ 下单消息消费者：异步落库削峰，异常返回 RECONSUME_LATER 触发重试与死信机制。
 */
@Component
public class OrderMqConsumer {

    private static final Logger log = LoggerFactory.getLogger(OrderMqConsumer.class);
    private static final String GROUP = "GID_seckill_order";

    private final SeckillProperties props;
    private final ObjectMapper om;
    private final MqOrderService mqOrderService;

    private DefaultMQPushConsumer consumer;

    public OrderMqConsumer(SeckillProperties props, ObjectMapper om, MqOrderService mqOrderService) {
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
        consumer.setConsumeThreadMin(2);
        consumer.setConsumeThreadMax(Math.max(2, cfg.getConsumerThreads()));
        try {
            consumer.subscribe(cfg.getTopicOrder(), "*");
        } catch (Exception e) {
            log.error("订阅 {} 失败", cfg.getTopicOrder(), e);
            return;
        }
        consumer.registerMessageListener((MessageListenerConcurrently) (msgs, ctx) -> {
            for (MessageExt m : msgs) {
                try {
                    mqOrderService.handleOrderCreated(om.readValue(m.getBody(), OrderMessage.class));
                } catch (Exception e) {
                    // 抛出去 → 这条消息重试。重试 16 次后进死信队列
                    log.error("下单消息处理失败 msgId={} 第{}次重试", m.getMsgId(), m.getReconsumeTimes(), e);
                    return ConsumeConcurrentlyStatus.RECONSUME_LATER;
                }
            }
            return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
        });
        startWithRetry(cfg.getTopicOrder());
    }

    /** topic 可能还没建出来（第一次跑），重试几次比直接失败友好 */
    private void startWithRetry(String topic) {
        for (int i = 1; i <= 3; i++) {
            try {
                consumer.start();
                log.info("RocketMQ 消费者已启动 group={} topic={}", GROUP, topic);
                return;
            } catch (Exception e) {
                log.warn("消费者启动失败（第 {} 次）: {}", i, e.getMessage());
                try {
                    Thread.sleep(3000);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
        log.error("RocketMQ 消费者最终启动失败，v4 链路不可用（不影响 v1~v3）");
        consumer = null;
    }

    @PreDestroy
    public void stop() {
        if (consumer != null) {
            consumer.shutdown();
        }
    }
}
