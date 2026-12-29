package com.example.seckill.controller;

import com.example.seckill.common.Result;
import com.example.seckill.entity.SeckillOrder;
import com.example.seckill.service.AsyncOrderService;
import com.example.seckill.service.IdempotentService;
import com.example.seckill.service.RateLimitService;
import com.example.seckill.service.SeckillService;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.util.StringUtils;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

/**
 * 秒杀核心接口（v1 基线复现、v2 同步 Lua+事务落库、v3 Redis 队列异步削峰）。
 * 演示环境通过 URL 参数传入 userId，生产环境应从登录鉴权上下文解析。
 */
@RestController
@RequestMapping("/api/seckill")
public class SeckillController {

    private final SeckillService seckillService;
    private final RateLimitService rateLimitService;
    private final IdempotentService idempotentService;
    private final AsyncOrderService asyncOrderService;

    public SeckillController(SeckillService seckillService,
                             RateLimitService rateLimitService,
                             IdempotentService idempotentService,
                             AsyncOrderService asyncOrderService) {
        this.seckillService = seckillService;
        this.rateLimitService = rateLimitService;
        this.idempotentService = idempotentService;
        this.asyncOrderService = asyncOrderService;
    }

    /** v1：保留先读后写竞态，用于复现并发超卖 */
    @PostMapping("/v1/{activityId}")
    public Result<String> v1(@PathVariable long activityId,
                             @RequestParam(defaultValue = "1") long userId) {
        return Result.ok(seckillService.seckillV1(userId, activityId));
    }

    /** v2：Redis Lua 预扣 + MySQL 事务性条件更新与唯一索引兜底（同步链路） */
    @PostMapping("/v2/{activityId}")
    public Result<String> v2(@PathVariable long activityId,
                             @RequestParam(defaultValue = "1") long userId,
                             @RequestParam(required = false) String requestId,
                             HttpServletRequest request) {
        Result<String> blocked = checkLimit(userId, request);
        if (blocked != null) {
            return blocked;
        }
        return doIdempotent(userId, requestId,
                () -> seckillService.seckillV2(userId, activityId, requestId));
    }

    /** v3：Redis 原子扣库存 + List 异步队列削峰，立即返回 ticket */
    @PostMapping("/v3/{activityId}")
    public Result<String> v3(@PathVariable long activityId,
                             @RequestParam(defaultValue = "1") long userId,
                             @RequestParam(required = false) String requestId,
                             HttpServletRequest request) {
        Result<String> blocked = checkLimit(userId, request);
        if (blocked != null) {
            return blocked;
        }
        return doIdempotent(userId, requestId,
                () -> asyncOrderService.submit(userId, activityId, requestId));
    }

    /** v3 的排队结果 */
    @GetMapping("/result/{ticket}")
    public Result<Map<String, Object>> result(@PathVariable String ticket) {
        return Result.ok(asyncOrderService.getResult(ticket));
    }

    @GetMapping("/order/{orderNo}")
    public Result<SeckillOrder> order(@PathVariable String orderNo) {
        return Result.ok(seckillService.getOrder(orderNo));
    }

    // ============================================================

    /** 用户维度 + IP 维度双重限流。返回 null 表示放行 */
    private Result<String> checkLimit(long userId, HttpServletRequest request) {
        if (!rateLimitService.allowUser(userId)) {
            return Result.fail(4009, "操作太频繁，请稍后再试");
        }
        if (!rateLimitService.allowIp(clientIp(request))) {
            return Result.fail(4009, "当前网络请求过多，请稍后再试");
        }
        return null;
    }

    /**
     * 幂等的通用包装：同一个 userId + requestId 只会真正执行一次业务，
     * 后面重复来的请求直接把第一次的订单号还回去。
     */
    private Result<String> doIdempotent(long userId, String requestId,
                                        java.util.function.Supplier<String> action) {
        if (!StringUtils.hasText(requestId)) {
            return Result.ok(action.get());
        }
        String prev = idempotentService.tryLock(userId, requestId);
        if (prev != null) {
            if (idempotentService.isPending(prev)) {
                return Result.fail(4010, "请求处理中，请稍后查询");
            }
            // 重复提交直接返回首次生成的订单号或 ticket
            return Result.ok(prev);
        }
        try {
            String result = action.get();
            idempotentService.finish(userId, requestId, result);
            return Result.ok(result);
        } catch (RuntimeException e) {
            // 业务失败释放幂等占位，允许用户重试
            idempotentService.release(userId, requestId);
            throw e;
        }
    }

    private String clientIp(HttpServletRequest request) {
        String ip = request.getHeader("X-Forwarded-For");
        if (StringUtils.hasText(ip) && !"unknown".equalsIgnoreCase(ip)) {
            int i = ip.indexOf(',');
            return i > 0 ? ip.substring(0, i).trim() : ip.trim();
        }
        return request.getRemoteAddr();
    }
}
