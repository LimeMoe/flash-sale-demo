package com.example.seckill.mq;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * 一条「订单引用」。延迟取消消息和支付成功消息都用它。
 * <p>
 * 注意这里不带 {@code status}：
 * 消息里存状态是最常见的坑 —— 消息发出到消费可能隔了几秒甚至几分钟，
 * 这期间订单可能已经被支付/被取消。消费者必须回表查「当前」状态，而不是信消息里的旧状态。
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class OrderPayload {

    private String orderNo;
    private long userId;
    private long activityId;
}
