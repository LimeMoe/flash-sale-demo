package com.example.seckill.mq;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * 异步下单削峰消息体，携带消费者独立落库与回写结果所需字段。
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class OrderMessage {

    /** 谁买的 */
    private long userId;

    /** 买的哪一场 */
    private long activityId;

    /** 排队凭证，用户可以拿它轮询结果 */
    private String ticket;

    /** 幂等键。消费者落库成功后要用它把「已出单号」写回 Redis，保证重试能拿到同一单 */
    private String requestId;

    /** 发送时间，排查积压时用 */
    private long sendTime;
}
