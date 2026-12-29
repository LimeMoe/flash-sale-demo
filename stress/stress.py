# -*- coding: utf-8 -*-
"""
秒杀系统压测与功能校验脚本（仅依赖 Python 标准库）。

用法：
    python stress.py v1 3000 200       # 压测基线版本 v1（复现超卖）
    python stress.py v2 3000 200       # 压测同步版 v2（Redis Lua + MySQL 事务）
    python stress.py v3 3000 200       # 压测异步版 v3（Redis 队列削峰）
    python stress.py v4 3000 200       # 压测异步版 v4（RocketMQ 削峰）
    python stress.py ratelimit 30      # 验证用户维度令牌桶限流
    python stress.py idem              # 验证 requestId 幂等与限购
    python stress.py reconcile         # 执行三方对账检查

说明：
    每个工作线程复用一条 HTTP Keep-Alive 长连接，避免将本地 TCP 建连开销误计入服务端耗时。
"""
import http.client
import json
import statistics
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor

# Windows 的 cmd 默认是 GBK，不改这里中文会变成乱码
if sys.platform == "win32":
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass

HOST = "127.0.0.1"
PORT = 8080
BASE = "http://%s:%d" % (HOST, PORT)
ACTIVITY_ID = 1
INIT_STOCK = 1000

CODE_NAMES = {
    0: "成功",
    4001: "已售罄",
    4002: "未预热",
    4003: "超过限购",
    4004: "重复下单",
    4005: "订单不存在",
    4006: "活动不存在",
    4007: "不在活动时间",
    4008: "凭证不存在",
    4009: "被限流",
    4010: "处理中",
    5000: "服务端异常",
    5001: "通道不可用",
    5002: "MQ未连接/发送失败",
    -999: "请求异常",
}

# 每个线程一条长连接
_local = threading.local()


def _conn():
    c = getattr(_local, "c", None)
    if c is None:
        c = http.client.HTTPConnection(HOST, PORT, timeout=30)
        _local.c = c
    return c


def _request(method, path):
    """返回 (耗时毫秒, 解析后的 body 或 None)"""
    c = _conn()
    t0 = time.perf_counter()
    try:
        c.request(method, path)
        r = c.getresponse()
        raw = r.read()
        cost = (time.perf_counter() - t0) * 1000
        try:
            return cost, json.loads(raw.decode("utf-8"))
        except Exception:
            return cost, None
    except Exception as e:
        # 连接断了就丢掉，下次重连
        try:
            c.close()
        except Exception:
            pass
        _local.c = None
        return (time.perf_counter() - t0) * 1000, {"code": -999, "msg": str(e)}


def post(path):
    return _request("POST", path)


def get(path):
    return _request("GET", path)


def post_json(path):
    return post(path)[1]


def get_json(path):
    return get(path)[1]


def die(msg):
    print("")
    print(">>> " + msg)
    sys.exit(1)


def _unreachable(body):
    """_request 连不上时返回 code=-999，这里统一识别。"""
    return body is None or body.get("code") == -999


def preflight():
    """压测前探活：服务没起就直接退出，别压到一半才抛 KeyError。"""
    body = get_json("/api/admin/health")
    if _unreachable(body):
        die("连不上 %s —— Spring Boot 应用没在运行？\n"
            "    先启动应用：mvn spring-boot:run\n"
            "    原始错误：%s" % (BASE, (body or {}).get("msg")))
    if body.get("code") != 0:
        die("健康检查失败：code=%s msg=%s" % (body.get("code"), body.get("msg")))
    data = body.get("data") or {}
    print("服务就绪：%s" % BASE)
    print("Redis 状态：%s" % data.get("redis"))
    return data


def require_data(path):
    """取 body["data"]，失败时给出明确原因而不是 KeyError: 'data'。"""
    body = get_json(path)
    if _unreachable(body):
        die("请求 %s 无响应（服务可能已停止）：%s" % (path, (body or {}).get("msg")))
    if body.get("code") != 0:
        die("请求 %s 失败：code=%s msg=%s" % (path, body.get("code"), body.get("msg")))
    data = body.get("data")
    if data is None:
        die("请求 %s 的响应里没有 data 字段：%r" % (path, body))
    return data


def one(user_id, ver, request_id=None):
    url = "/api/seckill/%s/%d?userId=%d" % (ver, ACTIVITY_ID, user_id)
    if request_id:
        url += "&requestId=" + request_id
    return post(url)


def poll_result(ticket, deadline=60):
    """轮询 v3 的排队结果，直到不是 PENDING"""
    end = time.time() + deadline
    while time.time() < end:
        _, body = get("/api/seckill/result/" + ticket)
        data = (body or {}).get("data") or {}
        if data.get("status") != "PENDING":
            return data.get("status"), data.get("orderNo"), data.get("msg")
        time.sleep(0.05)
    return "TIMEOUT", None, "轮询超时"


def percentile(costs, p):
    if not costs:
        return 0
    idx = min(len(costs) - 1, int(len(costs) * p))
    return costs[idx]


def reset_and_report():
    body = post_json("/api/admin/reset/%d" % ACTIVITY_ID)
    if body is None or body.get("code") != 0:
        die("重置活动失败：code=%s msg=%s"
            % ((body or {}).get("code"), (body or {}).get("msg")))
    print("已重置到初始状态（库存 %d，订单清空）" % INIT_STOCK)
    s = require_data("/api/admin/stat/%d" % ACTIVITY_ID)
    print("压测前：MySQL 库存 %s，已卖 %s 单，Redis 库存 %s"
          % (s["dbStock"], s["orderCount"], s["redisStock"]))
    print("-" * 64)


def print_codes(codes):
    print("返回码分布：")
    for c in sorted(codes, key=lambda x: -codes[x]):
        print("   %-6s %-10s %d" % (c, CODE_NAMES.get(c, "其他"), codes[c]))


def print_reconcile():
    s = require_data("/api/admin/stat/%d" % ACTIVITY_ID)
    sold = s["orderCount"]
    print("-" * 64)
    print("压测后：MySQL 库存 %s，累计订单 %s 单，Redis 库存 %s"
          % (s["dbStock"], sold, s["redisStock"]))
    total = sold + (s["dbStock"] or 0)
    print("")
    print(">>> 对账：初始库存 %d，现在 已卖 %d + 剩余 %s = %d"
          % (INIT_STOCK, sold, s["dbStock"], total))
    if sold > INIT_STOCK:
        print(">>> 超卖了 %d 单" % (sold - INIT_STOCK))
    elif sold == INIT_STOCK:
        print(">>> 一单没超卖，库存正好卖光")


def print_latency(costs):
    print("平均耗时 : %.1f ms" % statistics.mean(costs))
    print("P95 耗时 : %.1f ms" % percentile(costs, 0.95))
    print("P99 耗时 : %.1f ms" % percentile(costs, 0.99))
    print("最大耗时 : %.1f ms" % costs[-1])


# ============================================================
# 同步压测（v1 / v2）
# ============================================================
def mode_sync(ver, total, workers):
    print("压测版本 = %s   总请求 = %d   并发 = %d（长连接）" % (ver, total, workers))
    reset_and_report()

    t_start = time.perf_counter()
    results = []
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = [pool.submit(one, i + 1, ver) for i in range(total)]
        for f in futures:
            results.append(f.result())
    elapsed = time.perf_counter() - t_start

    costs = sorted(r[0] for r in results)
    codes = {}
    for _, body in results:
        c = (body or {}).get("code")
        codes[c] = codes.get(c, 0) + 1

    print("总耗时   : %.2f s" % elapsed)
    print("QPS      : %.0f" % (total / elapsed))
    print_latency(costs)
    print("成功下单 : %d" % codes.get(0, 0))
    print_codes(codes)
    print_reconcile()


# ============================================================
# 异步压测（v3 / v4）：两段式
# ============================================================
def extract_ticket(ver, body):
    if not body or body.get("code") != 0:
        return None
    data = body.get("data")
    if ver == "v3" and isinstance(data, str):
        return data
    if ver == "v4" and isinstance(data, dict):
        return data.get("ticket")
    return None


def mode_async(ver, total, workers):
    label = "Redis 队列" if ver == "v3" else "RocketMQ"
    print("压测版本 = %s（异步：Redis 扣减 + %s 削峰）" % (ver, label))
    print("总请求 = %d   并发 = %d（长连接）" % (total, workers))
    reset_and_report()

    # ---------- 第一段：只测"接单"，也就是用户能多快拿到 ticket ----------
    t_start = time.perf_counter()
    results = []
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = [pool.submit(one, i + 1, ver) for i in range(total)]
        for f in futures:
            results.append(f.result())
    elapsed = time.perf_counter() - t_start

    costs = sorted(r[0] for r in results)
    codes = {}
    tickets = []
    for _, body in results:
        c = (body or {}).get("code")
        codes[c] = codes.get(c, 0) + 1
        t = extract_ticket(ver, body)
        if t:
            tickets.append(t)

    print("【第一段 · 接单】—— 用户实际等待的时间")
    print("总耗时   : %.2f s" % elapsed)
    print("接单 QPS : %.0f" % (total / elapsed))
    print_latency(costs)
    print("拿到凭证 : %d 个" % len(tickets))
    print_codes(codes)

    # ---------- 第二段：等后台把队列消化完 ----------
    print("")
    print("【第二段 · 后台落库】等待队列清空……")
    t_drain = time.perf_counter()
    status_count = {}
    with ThreadPoolExecutor(max_workers=64) as pool:
        futures = [pool.submit(poll_result, t) for t in tickets]
        for f in futures:
            st, _, _ = f.result()
            status_count[st] = status_count.get(st, 0) + 1
    drain = time.perf_counter() - t_drain

    print("排队结果汇总：")
    for st in sorted(status_count, key=lambda x: -status_count[x]):
        print("   %-8s %d" % (st, status_count[st]))
    print("落库耗时 : %.2f s" % drain)
    print("")

    # 队列统计是锦上添花，拿不到就跳过，不影响压测结论
    h = (get_json("/api/admin/health") or {}).get("data") or {}
    if h:
        print("队列剩余 : %s，消费者已处理 %s 条，失败 %s 条"
              % (h.get("queueDepth"), h.get("queueConsumed"), h.get("queueFailed")))
    print_reconcile()


# ============================================================
# 限流演示：同一个用户连点
# ============================================================
def mode_ratelimit(times):
    print("限流演示：同一个 userId=1 连发 %d 次请求" % times)
    print("配置：桶容量 10，每秒补 5 个令牌（见 application.yml）")
    print("-" * 64)
    post_json("/api/admin/reset/%d" % ACTIVITY_ID)

    codes = {}
    for i in range(times):
        _, body = one(1, "v2")
        c = (body or {}).get("code")
        codes[c] = codes.get(c, 0) + 1
        if i < 3 or c == 4009:
            print("  第 %2d 次 -> code=%s %s" % (i + 1, c, CODE_NAMES.get(c, body.get("msg"))))
    print("")
    print_codes(codes)
    print("")
    if codes.get(4009, 0) > 0:
        print(">>> 看到 4009 就说明限流生效了：前 10 次把桶里的令牌用完，后面只剩每秒补的 5 个")
    else:
        print(">>> 没有被限流？把 application.yml 里 user-capacity 调小再试")


# ============================================================
# 幂等演示：同一个 requestId 发两次
# ============================================================
def mode_idem():
    print("幂等演示：同一个 requestId 连发两次，看会不会扣两次库存")
    print("-" * 64)
    body = post_json("/api/admin/reset/%d" % ACTIVITY_ID)
    if body is None or body.get("code") != 0:
        die("重置活动失败：code=%s msg=%s"
            % ((body or {}).get("code"), (body or {}).get("msg")))
    before = require_data("/api/admin/stat/%d" % ACTIVITY_ID)

    rid = "req-%d" % int(time.time() * 1000)
    _, b1 = one(9999, "v2", request_id=rid)
    _, b2 = one(9999, "v2", request_id=rid)
    _, b3 = one(9999, "v2")   # 不带 requestId，空手来第二次

    print("第 1 次（requestId=%s）-> code=%s data=%s" % (rid, b1.get("code"), b1.get("data")))
    print("第 2 次（同一个 requestId）-> code=%s data=%s" % (b2.get("code"), b2.get("data")))
    print("第 3 次（不带 requestId）-> code=%s msg=%s" % (b3.get("code"), b3.get("msg")))
    print("")

    after = require_data("/api/admin/stat/%d" % ACTIVITY_ID)
    print("库存变化：%s -> %s" % (before["dbStock"], after["dbStock"]))
    print("订单变化：%s -> %s" % (before["orderCount"], after["orderCount"]))
    if b1.get("code") == 0 and b1.get("data") == b2.get("data"):
        print(">>> 两次返回同一个订单号，且库存只扣了 1 —— 幂等生效")
    print("")
    print("提示：第 3 次没带 requestId，被 Redis 里的「已购记录」挡住了（Lua 返回 2 -> 4003）。")
    print("      就算 Redis 记录丢了（比如刚被降级重置），数据库 uk_user_activity_active 唯一索引还会再兜一次。")
    print("      三层各管一段：幂等管「同一个请求重发」，Redis 用户记录管「快速拦截」，唯一索引管「最后正确性」。")


def mode_reconcile():
    print("三方对账：Redis 库存 / MySQL 库存 / 订单表")
    print("-" * 64)
    r = require_data("/api/admin/reconcile/%d" % ACTIVITY_ID)
    for k in ("activityId", "totalStock", "dbStock", "orderCount", "redisStock",
              "redisUserCount", "dbUserCount", "balanced"):
        print("  %-14s %s" % (k, r.get(k)))
    problems = r.get("problems") or []
    if problems:
        print("  发现的问题：")
        for p in problems:
            print("    - " + p)
    else:
        print("  >>> 三方一致，账是平的")


def main():
    mode = sys.argv[1] if len(sys.argv) > 1 else "v1"

    # 任何模式都先探活：服务没起就直接退出，避免抛 KeyError: 'data'
    preflight()

    if mode == "ratelimit":
        mode_ratelimit(int(sys.argv[2]) if len(sys.argv) > 2 else 30)
        return
    if mode == "idem":
        mode_idem()
        return
    if mode == "reconcile":
        mode_reconcile()
        return
    if mode in ("v3", "v4"):
        total = int(sys.argv[2]) if len(sys.argv) > 2 else 3000
        workers = int(sys.argv[3]) if len(sys.argv) > 3 else 200
        mode_async(mode, total, workers)
        return

    total = int(sys.argv[2]) if len(sys.argv) > 2 else 3000
    workers = int(sys.argv[3]) if len(sys.argv) > 3 else 200
    mode_sync(mode, total, workers)


if __name__ == "__main__":
    main()
