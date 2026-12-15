package com.example.seckill.service;

import com.example.seckill.config.SeckillProperties;
import com.example.seckill.entity.Activity;
import com.example.seckill.exception.BizException;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 队列消费者：从 Redis List 里取任务，落库，把结果写回 Redis。
 *
 * 为什么用 Redis List 而不是 RocketMQ / Kafka？
 * 对于「学生项目 + 本地跑」这个前提，引入 MQ 意味着你要装一个中间件、配一堆依赖，
 * 而收益只是「更专业一点」。Redis List 的 BRPOP 已经是阻塞式消费，能做削峰，
 * 而且你本来就有 Redis —— 零额外成本。生产上确实该用 MQ（事务消息、死信、重试、监控），
 * 面试时你要能说出这个取舍，而不是说「我们项目用 Redis 就够了」。
 *
 * 为什么用 LPUSH + BRPOP（而不是 RPUSH + BLPOP）？
 * LPUSH 从左进、BRPOP 从右出，等于 FIFO 队列；反过来就是 LIFO 栈，先来的请求永远排最后。
 */
@Component
public class OrderQueueConsumer {

    private static final Logger log = LoggerFactory.getLogger(OrderQueueConsumer.class);

    private final StringRedisTemplate redis;
    private final SeckillProperties props;
    private final SeckillService seckillService;
    private final AsyncOrderService asyncOrderService;

    private final AtomicBoolean running = new AtomicBoolean(false);
    private final List<Thread> workers = new ArrayList<>();
    private final AtomicLong consumed = new AtomicLong(0);
    private final AtomicLong failed = new AtomicLong(0);

    public OrderQueueConsumer(StringRedisTemplate redis,
                              SeckillProperties props,
                              SeckillService seckillService,
                              AsyncOrderService asyncOrderService) {
        this.redis = redis;
        this.props = props;
        this.seckillService = seckillService;
        this.asyncOrderService = asyncOrderService;
    }

    @PostConstruct
    public void start() {
        int n = Math.max(1, props.getAsync().getConsumers());
        running.set(true);
        for (int i = 0; i < n; i++) {
            Thread t = new Thread(this::loop, "order-consumer-" + i);
            t.setDaemon(true);
            t.start();
            workers.add(t);
        }
        log.info("异步下单消费者已启动，线程数 = {}", n);
    }

    @PreDestroy
    public void stop() {
        running.set(false);
        for (Thread t : workers) {
            t.interrupt();
        }
        log.info("异步下单消费者已停止，累计处理 {} 条，失败 {} 条", consumed.get(), failed.get());
    }

    private void loop() {
        String queueKey = props.getAsync().getQueueKey();
        int timeout = Math.max(1, props.getAsync().getPollTimeoutSeconds());

        while (running.get()) {
            String payload;
            try {
                // BRPOP：队列空的时候会阻塞在 Redis 上，不占 CPU，有新任务立刻被唤醒
                payload = redis.opsForList().rightPop(queueKey, timeout, TimeUnit.SECONDS);
            } catch (DataAccessException e) {
                // 队列空的时候 BRPOP 会阻塞 timeout 秒，如果阻塞时长 > spring.data.redis.timeout，
                // Redis 客户端会先抛「command timed out」。这不是故障，就是队列里没消息。
                // 生产上应该让命令超时 > 阻塞时长，这里按「没消息」处理，免得每 2 秒刷一行 WARN。
                String msg = e.getMessage();
                if (msg != null && msg.contains("timed out")) {
                    continue;
                }
                log.warn("拉取队列失败，1 秒后重试：{}", msg);
                sleepQuietly(1000);
                continue;
            } catch (Exception e) {
                if (!running.get()) {
                    break;
                }
                log.warn("消费者异常", e);
                sleepQuietly(200);
                continue;
            }

            if (payload == null) {
                continue;
            }
            handle(payload);
        }
    }

    private void handle(String payload) {
        String[] p = payload.split("\\|");
        if (p.length < 3) {
            log.error("队列消息格式非法，直接丢弃：{}", payload);
            return;
        }
        long userId;
        long activityId;
        String ticket = p[2];
        try {
            userId = Long.parseLong(p[0]);
            activityId = Long.parseLong(p[1]);
        } catch (NumberFormatException e) {
            log.error("队列消息解析失败，直接丢弃：{}", payload);
            return;
        }

        try {
            Activity activity = seckillService.requireActivity(activityId);
            String orderNo = seckillService.persistOrder(userId, activity);
            asyncOrderService.writeResult(ticket, "SUCCESS", orderNo, "下单成功");
            consumed.incrementAndGet();
        } catch (BizException e) {
            // 售罄 / 重复下单，属于正常业务失败。persistOrder 内部已经把 Redis 库存补偿回去了
            asyncOrderService.writeResult(ticket, "FAILED", null, e.getMessage());
            failed.incrementAndGet();
        } catch (Exception e) {
            // 数据库挂了这种，消息已经出队了，只能记日志 + 让对账任务去发现差异。
            // 生产上这里要进死信队列并告警，这也是「Redis 当队列」比 MQ 差的地方之一。
            log.error("消费失败 ticket={} payload={}", ticket, payload, e);
            asyncOrderService.writeResult(ticket, "FAILED", null, "系统繁忙，请联系客服");
            failed.incrementAndGet();
        }
    }

    private void sleepQuietly(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
        }
    }

    public long getConsumed() {
        return consumed.get();
    }

    public long getFailed() {
        return failed.get();
    }
}
