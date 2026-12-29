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
 * v3 异步下单队列消费者：基于 Redis List（LPUSH + BRPOP）实现 FIFO 削峰落库。
 * 重试与死信能力由 v4 的 RocketMQ 链路承担。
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
                // BRPOP 阻塞时间大于 Lettuce 命令超时时会抛超时异常，按空轮询处理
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
        String requestId = p.length >= 4 && !p[3].isBlank() ? p[3] : null;
        try {
            userId = Long.parseLong(p[0]);
            activityId = Long.parseLong(p[1]);
        } catch (NumberFormatException e) {
            log.error("队列消息解析失败，直接丢弃：{}", payload);
            return;
        }

        try {
            Activity activity = seckillService.requireActivity(activityId);
            String orderNo = seckillService.persistOrder(userId, activity, requestId, ticket, true);
            asyncOrderService.writeResult(ticket, "SUCCESS", orderNo, "下单成功");
            consumed.incrementAndGet();
        } catch (BizException e) {
            asyncOrderService.writeResult(ticket, "FAILED", null, e.getMessage());
            failed.incrementAndGet();
        } catch (Exception e) {
            log.error("消费失败 ticket={} payload={}", ticket, payload, e);
            asyncOrderService.writeResult(ticket, "FAILED", null, "系统繁忙，请稍后重试");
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
