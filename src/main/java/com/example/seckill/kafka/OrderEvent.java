package com.example.seckill.kafka;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * 订单生命周期事件，发送至 Kafka 供统计、风控等独立消费组订阅。
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class OrderEvent {

    /** CREATED 创建 / PAID 已支付 / CANCELED 已取消 */
    private String type;
    private String orderNo;
    private long userId;
    private long activityId;
    private String amount;
    private long ts;
}
