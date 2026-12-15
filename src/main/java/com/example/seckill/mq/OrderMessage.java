package com.example.seckill.mq;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * 「有人抢到了，去落库」这条消息的内容。
 * <p>
 * 为什么要有它：下单接口扣完 Redis 库存就该立刻返回给用户了，
 * 落库这件事（写 MySQL）交给消费者慢慢做 —— 这就是「削峰」。
 * 消息体里必须带够消费者独立完成工作所需的一切字段，否则消费者还得回查，等于没异步。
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
