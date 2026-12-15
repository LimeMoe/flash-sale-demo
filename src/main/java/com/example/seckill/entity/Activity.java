package com.example.seckill.entity;

import lombok.Data;

import java.math.BigDecimal;
import java.time.LocalDateTime;

@Data
public class Activity {

    private Long id;
    private String goodsName;
    private BigDecimal price;
    private BigDecimal seckillPrice;
    private Integer totalStock;
    private Integer availableStock;
    private Integer limitPerUser;
    private LocalDateTime startTime;
    private LocalDateTime endTime;
}
