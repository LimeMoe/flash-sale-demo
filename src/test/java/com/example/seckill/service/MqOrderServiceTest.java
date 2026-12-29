package com.example.seckill.service;

import com.example.seckill.dao.ActivityDao;
import com.example.seckill.dao.OrderDao;
import com.example.seckill.entity.Activity;
import com.example.seckill.entity.SeckillOrder;
import com.example.seckill.exception.BizException;
import com.example.seckill.kafka.OrderEvent;
import com.example.seckill.kafka.OrderEventPublisher;
import com.example.seckill.mq.OrderMessage;
import com.example.seckill.mq.OrderPayload;
import com.example.seckill.mq.RocketMqProducer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.math.BigDecimal;
import java.time.LocalDateTime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class MqOrderServiceTest {

    @Mock
    private SeckillService seckillService;
    @Mock
    private AsyncOrderService asyncOrderService;
    @Mock
    private IdempotentService idempotentService;
    @Mock
    private RateLimitService rateLimitService;
    @Mock
    private RocketMqProducer producer;
    @Mock
    private OrderEventPublisher eventPublisher;
    @Mock
    private ActivityDao activityDao;
    @Mock
    private OrderDao orderDao;
    @Mock
    private StringRedisTemplate redis;

    private MqOrderService service;

    @BeforeEach
    void setUp() {
        service = new MqOrderService(
                seckillService, asyncOrderService, idempotentService, rateLimitService,
                producer, eventPublisher, activityDao, orderDao, redis);
    }

    @Test
    void submit_enforcesIpRateLimit() {
        when(producer.isReady()).thenReturn(true);
        when(rateLimitService.allowUser(1L)).thenReturn(true);
        when(rateLimitService.allowIp("127.0.0.1")).thenReturn(false);

        BizException ex = assertThrows(BizException.class,
                () -> service.submit(1L, 1L, "req-1", "127.0.0.1"));

        assertEquals(4009, ex.getCode());
        verify(idempotentService, never()).tryLock(1L, "req-1");
    }

    @Test
    void submit_returnsPendingConflictWhenIdempotentKeyInProgress() {
        when(producer.isReady()).thenReturn(true);
        when(rateLimitService.allowUser(1L)).thenReturn(true);
        when(rateLimitService.allowIp("127.0.0.1")).thenReturn(true);
        when(idempotentService.tryLock(1L, "req-1")).thenReturn("__PENDING__");
        when(idempotentService.isPending("__PENDING__")).thenReturn(true);

        BizException ex = assertThrows(BizException.class,
                () -> service.submit(1L, 1L, "req-1", "127.0.0.1"));

        assertEquals(4010, ex.getCode());
    }

    @Test
    void handleOrderCreated_skipsDuplicateMessageIdempotently() {
        SeckillOrder existing = new SeckillOrder();
        existing.setOrderNo("SK_DUP_1");
        when(orderDao.findByTicket("T_DUP_1")).thenReturn(existing);

        OrderMessage msg = new OrderMessage(5L, 1L, "T_DUP_1", "req-dup", System.currentTimeMillis());
        service.handleOrderCreated(msg);

        verify(seckillService, never()).persistOrder(any(Long.class), any(), any(), any(), any(Boolean.class));
        verify(seckillService, never()).rollbackRedis(any(Long.class), any(Long.class));
        verify(asyncOrderService).writeResult("T_DUP_1", "SUCCESS", "SK_DUP_1", "抢购成功，请尽快支付");
        verify(idempotentService).finish(5L, "req-dup", "SK_DUP_1");
    }

    @Test
    void handleDelayCancel_skipsAlreadyPaidOrder() {
        SeckillOrder paid = new SeckillOrder();
        paid.setOrderNo("SK_PAID");
        paid.setStatus(1);
        when(orderDao.findByOrderNo("SK_PAID")).thenReturn(paid);

        service.handleDelayCancel(new OrderPayload("SK_PAID", 8L, 1L));

        verify(orderDao, never()).cancel("SK_PAID");
        verify(activityDao, never()).restoreStock(1L, 1);
    }

    @Test
    void handleDelayCancel_cancelsUnpaidOrderAndClearsExactRequestId() {
        SeckillOrder unpaid = new SeckillOrder();
        unpaid.setOrderNo("SK_WAIT");
        unpaid.setUserId(8L);
        unpaid.setActivityId(1L);
        unpaid.setRequestId("req-888");
        unpaid.setAmount(new BigDecimal("4999.00"));
        unpaid.setStatus(0);
        when(orderDao.findByOrderNo("SK_WAIT")).thenReturn(unpaid);
        when(orderDao.cancel("SK_WAIT")).thenReturn(true);

        service.handleDelayCancel(new OrderPayload("SK_WAIT", 8L, 1L));

        verify(activityDao).restoreStock(1L, 1);
        verify(seckillService).rollbackRedis(1L, 8L);
        verify(idempotentService).clear(8L, "req-888");
        verify(eventPublisher).publish(any(OrderEvent.class));
    }
}
