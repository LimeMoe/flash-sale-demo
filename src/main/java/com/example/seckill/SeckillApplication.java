package com.example.seckill;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

/** @EnableScheduling 是为了让对账任务能定时跑（ReconcileService.scheduledReconcile） */
@SpringBootApplication
@EnableScheduling
public class SeckillApplication {

    public static void main(String[] args) {
        SpringApplication.run(SeckillApplication.class, args);
        System.out.println("========================================");
        System.out.println("  秒杀服务已启动  http://127.0.0.1:8080");
        System.out.println("  活动列表        http://127.0.0.1:8080/api/activity/list");
        System.out.println("  健康检查        http://127.0.0.1:8080/api/admin/health");
        System.out.println("========================================");
    }
}
