package com.example.seckill.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.time.Duration;

import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class OrderEventConsumerTest {

    @Mock
    private StringRedisTemplate redis;
    @Mock
    private ValueOperations<String, String> valueOps;

    private OrderEventConsumer consumer;
    private ObjectMapper om;

    @BeforeEach
    void setUp() {
        om = new ObjectMapper();
        consumer = new OrderEventConsumer(redis, om);
        when(redis.opsForValue()).thenReturn(valueOps);
    }

    @Test
    void onStats_deduplicatesRepeatedPaidEvent() throws Exception {
        String payload = om.writeValueAsString(
                new OrderEvent("PAID", "SK_100", 7L, 1L, "4999.00", System.currentTimeMillis()));
        when(valueOps.setIfAbsent(eq("seckill:stats:done:PAID:SK_100"), eq("1"), eq(Duration.ofDays(7))))
                .thenReturn(true, false);

        consumer.onStats(payload);
        consumer.onStats(payload);

        verify(valueOps, times(1)).increment("seckill:stats:paid:count");
        verify(valueOps, times(1)).increment("seckill:stats:gmv", 4999.0);
    }

    @Test
    void onRisk_deduplicatesRepeatedCreatedEvent() throws Exception {
        String payload = om.writeValueAsString(
                new OrderEvent("CREATED", "SK_200", 9L, 1L, "4999.00", System.currentTimeMillis()));
        when(valueOps.setIfAbsent(eq("seckill:risk:done:CREATED:SK_200"), eq("1"), eq(Duration.ofSeconds(60))))
                .thenReturn(true, false);
        when(valueOps.increment("seckill:risk:9")).thenReturn(1L);

        consumer.onRisk(payload);
        consumer.onRisk(payload);

        verify(valueOps, times(1)).increment("seckill:risk:9");
        verify(valueOps, never()).set(eq("seckill:risk:flag:9"), eq("SUSPECT"), eq(60L), eq(java.util.concurrent.TimeUnit.SECONDS));
    }
}
