package com.example.seckill.kafka;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * 订单事件：订单状态一旦变化，就往 Kafka 广播一条。
 * <p>
 * 关键区别 —— 这条消息不是「命令」，是「通告」：
 * 生产者不关心谁在听、听完做什么。以后要加「发短信」「算用户偏好」，
 * 只要再挂一个消费组，订单代码一行都不用改。这就是 Kafka 常说的「解耦」。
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
