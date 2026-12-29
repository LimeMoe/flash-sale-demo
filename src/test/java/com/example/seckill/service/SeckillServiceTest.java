package com.example.seckill.service;

import com.example.seckill.dao.ActivityDao;
import com.example.seckill.dao.OrderDao;
import com.example.seckill.entity.Activity;
import com.example.seckill.entity.SeckillOrder;
import com.example.seckill.exception.BizException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.RedisSystemException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.SimpleTransactionStatus;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class SeckillServiceTest {

    @Mock
    private ActivityDao activityDao;
    @Mock
    private OrderDao orderDao;
    @Mock
    private StringRedisTemplate redis;
    @Mock
    private ValueOperations<String, String> valueOps;
    @Mock
    private PlatformTransactionManager txManager;

    private SeckillService service;
    private Activity activity;
    private SimpleTransactionStatus txStatus;

    @BeforeEach
    void setUp() {
        service = new SeckillService(activityDao, orderDao, redis, new ObjectMapper(), txManager);
        txStatus = new SimpleTransactionStatus();
        activity = new Activity();
        activity.setId(1L);
        activity.setTotalStock(1000);
        activity.setAvailableStock(1000);
        activity.setLimitPerUser(1);
        activity.setSeckillPrice(new BigDecimal("4999.00"));
        activity.setStartTime(LocalDateTime.now().minusHours(1));
        activity.setEndTime(LocalDateTime.now().plusHours(1));
    }

    @Test
    void persistOrder_returnsExistingOrderWithoutRollbackOnDuplicateTicket() {
        SeckillOrder existing = new SeckillOrder();
        existing.setOrderNo("SK_EXISTING_001");
        when(orderDao.findByTicket("T1001")).thenReturn(existing);

        String orderNo = service.persistOrder(10L, activity, "req-1", "T1001", true);

        assertEquals("SK_EXISTING_001", orderNo);
        verify(activityDao, never()).deductStock(1L, 1);
        verify(redis, never()).execute(any(DefaultRedisScript.class), anyList(), any());
    }

    @Test
    void persistOrder_concurrentDuplicateTicket_doesNotRollbackRedisOrRestoreDb() {
        SeckillOrder existing = new SeckillOrder();
        existing.setOrderNo("SK_CONCURRENT_002");
        when(txManager.getTransaction(any())).thenReturn(txStatus);
        when(orderDao.findByTicket("T1002")).thenReturn(null, existing);
        when(activityDao.deductStock(1L, 1)).thenReturn(1);
        doAnswer(inv -> {
            throw new DuplicateKeyException("uk_ticket");
        }).when(orderDao).insert(any(SeckillOrder.class));

        String orderNo = service.persistOrder(10L, activity, "req-2", "T1002", true);

        assertEquals("SK_CONCURRENT_002", orderNo);
        verify(txManager).rollback(txStatus);
        verify(activityDao, never()).restoreStock(1L, 1);
        verify(redis, never()).execute(any(DefaultRedisScript.class), anyList(), any());
    }

    @Test
    void persistOrder_soldOutInDb_marksRollbackAndExecutesAtomicRedisRollback() {
        when(txManager.getTransaction(any())).thenReturn(txStatus);
        when(activityDao.deductStock(1L, 1)).thenReturn(0);

        BizException ex = assertThrows(BizException.class,
                () -> service.persistOrder(11L, activity, "req-3", null, true));

        assertEquals(4001, ex.getCode());
        assertTrue(txStatus.isRollbackOnly());
        ArgumentCaptor<List<String>> keysCaptor = ArgumentCaptor.forClass(List.class);
        verify(redis).execute(any(DefaultRedisScript.class), keysCaptor.capture(), eq("1"), eq("11"));
        assertEquals(List.of("seckill:stock:1", "seckill:user:1"), keysCaptor.getValue());
    }

    @Test
    void tryDeductInRedis_throwsOnScriptErrorInsteadOfSilentDegrade() {
        when(redis.execute(any(DefaultRedisScript.class), anyList(), any(), any(), any()))
                .thenThrow(new RedisSystemException("ERR Error running script", new RuntimeException("lua nil")));

        BizException ex = assertThrows(BizException.class, () -> service.tryDeductInRedis(1L, activity));
        assertEquals(5000, ex.getCode());
    }

    @Test
    void seckillV2_degradesToDbOnlyWhenRedisConnectionDown() {
        when(redis.opsForValue()).thenReturn(valueOps);
        when(valueOps.get("seckill:activity:1")).thenThrow(new RedisConnectionFailureException("down"));
        when(activityDao.findById(1L)).thenReturn(activity);
        when(redis.execute(any(DefaultRedisScript.class), anyList(), any(), any(), any()))
                .thenThrow(new RedisConnectionFailureException("down"));
        when(txManager.getTransaction(any())).thenReturn(txStatus);
        when(activityDao.deductStock(1L, 1)).thenReturn(1);

        String orderNo = service.seckillV2(22L, 1L, "req-22");

        assertTrue(orderNo.startsWith("SK"));
        verify(orderDao).insert(any(SeckillOrder.class));
    }
}
