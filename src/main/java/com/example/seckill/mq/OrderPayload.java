package com.example.seckill.mq;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * 订单事件引用（用于延迟关单与支付积分消息）。
 * 不携带 status 字段，消费者必须回表查询当前最新订单状态。
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class OrderPayload {

    private String orderNo;
    private long userId;
    private long activityId;
}
