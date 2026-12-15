package com.example.seckill.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

/**
 * 把 application.yml 里 seckill.* 的配置读到这个对象里。
 * 好处：想调限流阈值不用改代码，改 yml 重启就行 —— 面试被问「参数怎么定」时这是加分项。
 */
@Data
@Component
@ConfigurationProperties(prefix = "seckill")
public class SeckillProperties {

    private RateLimit rateLimit = new RateLimit();
    private Async async = new Async();
    private Reconcile reconcile = new Reconcile();
    private Mq mq = new Mq();
    private Kafka kafka = new Kafka();

    @Data
    public static class RateLimit {
        /** 总开关，压测想排除限流干扰时可以设 false */
        private boolean enabled = true;
        /** 单个用户：桶容量（允许多大的瞬时突发） */
        private int userCapacity = 10;
        /** 单个用户：每秒补充几个令牌（长期平均 QPS 上限） */
        private int userRate = 5;
        /** 单个 IP：桶容量 */
        private int ipCapacity = 3000;
        /** 单个 IP：每秒补充几个令牌 */
        private int ipRate = 3000;
    }

    @Data
    public static class Async {
        /** 下单队列的 key */
        private String queueKey = "seckill:queue:order";
        /** 后台消费线程数 */
        private int consumers = 4;
        /** 消费者 BRPOP 的阻塞秒数 */
        private int pollTimeoutSeconds = 2;
    }

    @Data
    public static class Reconcile {
        /** 定时对账开关 */
        private boolean enabled = true;
        /** 对账间隔（毫秒） */
        private long intervalMs = 60000;
        /** 定时对账发现不一致时是否自动修复 */
        private boolean autoFix = false;
    }

    @Data
    public static class Mq {
        /** 总开关。中间件没装也能启动，只是 v4 / 支付链路不可用 */
        private boolean enabled = true;
        private String namesrv = "127.0.0.1:9876";
        private String producerGroup = "seckill-producer";
        /** 削峰：下单消息 */
        private String topicOrder = "seckill-order-topic";
        /** 延迟消息：超时未支付自动取消 */
        private String topicOrderDelay = "seckill-order-delay-topic";
        /** 事务消息：支付成功加积分 */
        private String topicOrderPaid = "seckill-order-paid-topic";
        /** RocketMQ 延迟等级 1~18，2=5s */
        private int delayLevel = 2;
        private int consumerThreads = 4;
    }

    @Data
    public static class Kafka {
        private boolean enabled = true;
        private String topicOrderCreated = "seckill-order-created";
    }
}
