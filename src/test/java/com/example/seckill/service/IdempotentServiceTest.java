package com.example.seckill.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class IdempotentServiceTest {

    @Mock
    private StringRedisTemplate redis;
    @Mock
    private ValueOperations<String, String> valueOps;

    private IdempotentService service;

    @BeforeEach
    void setUp() {
        service = new IdempotentService(redis);
    }

    @Test
    void tryLock_returnsNullFirstThenPendingOrOrderNo() {
        when(redis.opsForValue()).thenReturn(valueOps);
        when(valueOps.setIfAbsent("seckill:idem:5:req-a", "__PENDING__", 10, TimeUnit.MINUTES))
                .thenReturn(true, false, false);
        when(valueOps.get("seckill:idem:5:req-a"))
                .thenReturn("__PENDING__", "SK_500");

        assertNull(service.tryLock(5L, "req-a"));
        String pending = service.tryLock(5L, "req-a");
        assertTrue(service.isPending(pending));
        assertEquals("SK_500", service.tryLock(5L, "req-a"));
    }

    @Test
    void clear_deletesOnlyExactKeyWithoutKeysScan() {
        service.clear(5L, "req-a");
        service.clear(5L, null);

        verify(redis).delete("seckill:idem:5:req-a");
        verify(redis, never()).keys(org.mockito.ArgumentMatchers.anyString());
    }
}
