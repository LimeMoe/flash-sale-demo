package com.example.seckill.entity;

import lombok.Data;

import java.math.BigDecimal;
import java.time.LocalDateTime;

@Data
public class SeckillOrder {

    private Long id;
    private String orderNo;
    private Long userId;
    private Long activityId;
    private BigDecimal amount;
    private Integer status;
    private String requestId;
    private String ticket;
    private LocalDateTime createTime;
}
