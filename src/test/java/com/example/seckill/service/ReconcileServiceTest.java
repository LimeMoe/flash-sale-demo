package com.example.seckill.service;

import com.example.seckill.config.SeckillProperties;
import com.example.seckill.dao.ActivityDao;
import com.example.seckill.dao.OrderDao;
import com.example.seckill.entity.Activity;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.HashOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class ReconcileServiceTest {

    @Mock
    private ActivityDao activityDao;
    @Mock
    private OrderDao orderDao;
    @Mock
    private StringRedisTemplate redis;
    @Mock
    private ValueOperations<String, String> valueOps;
    @Mock
    private HashOperations<String, Object, Object> hashOps;

    private ReconcileService service;
    private Activity activity;

    @BeforeEach
    void setUp() {
        service = new ReconcileService(activityDao, orderDao, redis, new SeckillProperties());
        activity = new Activity();
        activity.setId(1L);
        activity.setTotalStock(100);
        when(activityDao.findById(1L)).thenReturn(activity);
        when(redis.opsForValue()).thenReturn(valueOps);
        when(redis.opsForHash()).thenReturn(hashOps);
    }

    @Test
    void reconcileFix_backfillsNumericCountsAndRepairsCorruptValue() {
        when(activityDao.findStock(1L)).thenReturn(98);
        when(orderDao.countByActivity(1L)).thenReturn(2);
        Map<Long, Integer> dbCounts = new LinkedHashMap<>();
        dbCounts.put(101L, 1);
        dbCounts.put(102L, 2);
        when(orderDao.listActiveUserCounts(1L)).thenReturn(dbCounts);

        when(valueOps.get("seckill:stock:1")).thenReturn("97");
        Map<Object, Object> redisHash = new LinkedHashMap<>();
        redisHash.put("101", "REPAIRED");
        when(hashOps.entries("seckill:user:1")).thenReturn(redisHash);

        Map<String, Object> result = service.reconcile(1L, true);

        assertEquals(false, result.get("balanced"));
        verify(valueOps).set("seckill:stock:1", "98");
        verify(redis).delete("seckill:user:1");

        ArgumentCaptor<Map<Object, Object>> mapCaptor = ArgumentCaptor.forClass(Map.class);
        verify(hashOps).putAll(eq("seckill:user:1"), mapCaptor.capture());
        assertEquals("1", mapCaptor.getValue().get("101"));
        assertEquals("2", mapCaptor.getValue().get("102"));
        assertFalse(mapCaptor.getValue().containsValue("REPAIRED"));
    }

    @Test
    void reconcile_reportsBalancedWhenStockAndActiveCountsMatch() {
        when(activityDao.findStock(1L)).thenReturn(98);
        when(orderDao.countByActivity(1L)).thenReturn(2);
        when(orderDao.listActiveUserCounts(1L)).thenReturn(Map.of(101L, 1, 102L, 1));
        when(valueOps.get("seckill:stock:1")).thenReturn("98");
        when(hashOps.entries("seckill:user:1")).thenReturn(Map.of("101", "1", "102", "1"));

        Map<String, Object> result = service.reconcile(1L, false);

        assertTrue((Boolean) result.get("balanced"));
        assertTrue(((List<?>) result.get("problems")).isEmpty());
    }
}
