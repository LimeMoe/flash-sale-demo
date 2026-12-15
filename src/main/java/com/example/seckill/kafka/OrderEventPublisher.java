package com.example.seckill.kafka;

import com.example.seckill.config.SeckillProperties;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * 往 Kafka 发订单事件。
 * <p>
 * 【重要】这里全程 try-catch 且**不抛异常**：Kafka 挂了绝不能影响下单主流程。
 * 这是「异步解耦」的代价 —— 你必须接受「统计可能少一笔」，
 * 换取「Kafka 挂了用户照样能下单」。反过来如果是扣库存，就绝不能这么写。
 * 面试被追问「消息丢了怎么办」时，答案就是这句话 + 一条对账兜底。
 */
@Component
public class OrderEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(OrderEventPublisher.class);

    private final KafkaTemplate<String, String> kafka;
    private final SeckillProperties props;
    private final ObjectMapper om;

    public OrderEventPublisher(KafkaTemplate<String, String> kafka,
                               SeckillProperties props,
                               ObjectMapper om) {
        this.kafka = kafka;
        this.props = props;
        this.om = om;
    }

    public void publish(OrderEvent event) {
        if (!props.getKafka().isEnabled()) {
            return;
        }
        try {
            String json = om.writeValueAsString(event);
            // key 用 userId：同一个用户的事件进同一个分区，消费时天然有序
            kafka.send(props.getKafka().getTopicOrderCreated(), String.valueOf(event.getUserId()), json)
                    .whenComplete((r, ex) -> {
                        if (ex != null) {
                            log.warn("Kafka 事件发送失败 type={} orderNo={} : {}",
                                    event.getType(), event.getOrderNo(), ex.getMessage());
                        }
                    });
        } catch (Exception e) {
            log.warn("Kafka 事件序列化/发送异常 type={} orderNo={}", event.getType(), event.getOrderNo(), e);
        }
    }
}
