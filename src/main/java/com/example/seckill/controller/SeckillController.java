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
 * 真实项目里 userId 从登录 token 里取，这里为了你能直接用浏览器调，
 * 做成 query 参数。面试被问"你怎么拿用户身份"时，别照抄这个写法。
 *
 * 整个秒杀请求在这里经过 4 道关，顺序很重要：
 *   ① 限流（最便宜，先挡掉刷接口的）
 *   ② 幂等（挡掉重复提交的）
 *   ③ 扣库存（Redis Lua）
 *   ④ 落库（同步 v2 立刻做 / 异步 v3 丢队列）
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

    /**
     * v1：有超卖漏洞的版本，用来复现问题。
     * 注意它**故意没有加限流** —— 加了你就压不出超卖了，这个接口存在的唯一目的就是复现 bug。
     */
    @PostMapping("/v1/{activityId}")
    public Result<String> v1(@PathVariable long activityId,
                             @RequestParam(defaultValue = "1") long userId) {
        return Result.ok(seckillService.seckillV1(userId, activityId));
    }

    /**
     * v2：Redis Lua + 数据库兜底 —— 同步链路，走完了限流、幂等、降级。
     *
     * @param requestId 客户端生成的唯一 ID（一次点击一个）。不传就不做幂等，传了就保证不会重复下单。
     */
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
                () -> seckillService.seckillV2(userId, activityId));
    }

    /**
     * v3：异步链路 —— 只做「Redis 扣库存 + 入队」，立刻返回 ticket，落库交给后台。
     * 前端拿 ticket 去 /api/seckill/result/{ticket} 轮询。
     */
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
                () -> asyncOrderService.submit(userId, activityId));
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
            // 这就是幂等的价值：用户重试，拿到的是同一个订单号，库存不会被扣第二次
            return Result.ok(prev);
        }
        try {
            String result = action.get();
            idempotentService.finish(userId, requestId, result);
            return Result.ok(result);
        } catch (RuntimeException e) {
            // 业务失败（售罄、超限）不是幂等的结果，释放占位让人家能重试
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
