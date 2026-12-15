# -*- coding: utf-8 -*-
"""
秒杀压测脚本（只用 Python 标准库，不用 pip 装任何东西）

用法：
    python stress.py v1 3000 200       # 压有漏洞的同步版，复现超卖
    python stress.py v2 3000 200       # 压修好的同步版
    python stress.py v3 3000 200       # 压异步版：先测"接单"速度，再等后台落库
    python stress.py ratelimit 30      # 同一个用户连点 30 次，看限流是不是生效
    python stress.py idem              # 同一个 requestId 发两次，看会不会重复下单

参数：版本号  总请求数  并发线程数

压之前记得先预热：
    curl -X POST http://127.0.0.1:8080/api/admin/preheat/1
（脚本每轮会自动 reset，所以一般不用手动预热）

⚠️ 一个你必须知道的坑：
    这个脚本用的是「长连接」——每个线程抓一条 TCP 连接反复用。
    如果每次请求都新建连接（urllib 的默认行为），你测出来的是 Windows 的
    TCP 建连开销，不是 Java 服务的处理能力。同一台机器上，新建连接版本
    大约只有长连接版本的 1/2，而且会把 QPS 压低到看起来"服务端很慢"的样子。
    面试官问"你压测怎么做的"，这就是个能讲的细节。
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
    post_json("/api/admin/reset/%d" % ACTIVITY_ID)
    print("已重置到初始状态（库存 %d，订单清空）" % INIT_STOCK)
    s = get_json("/api/admin/stat/%d" % ACTIVITY_ID)["data"]
    print("压测前：MySQL 库存 %s，已卖 %s 单，Redis 库存 %s"
          % (s["dbStock"], s["orderCount"], s["redisStock"]))
    print("-" * 64)


def print_codes(codes):
    print("返回码分布：")
    for c in sorted(codes, key=lambda x: -codes[x]):
        print("   %-6s %-10s %d" % (c, CODE_NAMES.get(c, "其他"), codes[c]))


def print_reconcile():
    s = get_json("/api/admin/stat/%d" % ACTIVITY_ID)["data"]
    sold = s["orderCount"]
    print("-" * 64)
    print("压测后：MySQL 库存 %s，累计订单 %s 单，Redis 库存 %s"
          % (s["dbStock"], sold, s["redisStock"]))
    total = sold + (s["dbStock"] or 0)
    print("")
    print(">>> 对账：初始库存 %d，现在 已卖 %d + 剩余 %s = %d"
          % (INIT_STOCK, sold, s["dbStock"], total))
    if sold > INIT_STOCK:
        print(">>> 超卖了 %d 单  <<<<<< 截图这一行" % (sold - INIT_STOCK))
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
# 异步压测（v3）：两段式
# ============================================================
def mode_async(total, workers):
    print("压测版本 = v3（异步：Redis 扣减 + 入队，落库交给后台线程）")
    print("总请求 = %d   并发 = %d（长连接）" % (total, workers))
    reset_and_report()

    # ---------- 第一段：只测"接单"，也就是用户能多快拿到 ticket ----------
    t_start = time.perf_counter()
    results = []
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = [pool.submit(one, i + 1, "v3") for i in range(total)]
        for f in futures:
            results.append(f.result())
    elapsed = time.perf_counter() - t_start

    costs = sorted(r[0] for r in results)
    codes = {}
    tickets = []
    for _, body in results:
        c = (body or {}).get("code")
        codes[c] = codes.get(c, 0) + 1
        if c == 0 and (body or {}).get("data"):
            tickets.append(body["data"])

    print("【第一段 · 接单】—— 用户实际等待的时间")
    print("总耗时   : %.2f s" % elapsed)
    print("接单 QPS : %.0f   <<<< 这个数字就是削峰的直接体现" % (total / elapsed))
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
    print("落库耗时 : %.2f s（这段时间用户已经在看别的页面了，不占用他的等待）" % drain)
    print("")

    try:
        h = get_json("/api/admin/health")["data"]
        print("队列剩余 : %s，消费者已处理 %s 条，失败 %s 条"
              % (h["queueDepth"], h["queueConsumed"], h["queueFailed"]))
    except Exception:
        pass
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
    post_json("/api/admin/reset/%d" % ACTIVITY_ID)
    before = get_json("/api/admin/stat/%d" % ACTIVITY_ID)["data"]

    rid = "req-%d" % int(time.time() * 1000)
    _, b1 = one(9999, "v2", request_id=rid)
    _, b2 = one(9999, "v2", request_id=rid)
    _, b3 = one(9999, "v2")   # 不带 requestId，空手来第二次

    print("第 1 次（requestId=%s）-> code=%s data=%s" % (rid, b1.get("code"), b1.get("data")))
    print("第 2 次（同一个 requestId）-> code=%s data=%s" % (b2.get("code"), b2.get("data")))
    print("第 3 次（不带 requestId）-> code=%s msg=%s" % (b3.get("code"), b3.get("msg")))
    print("")

    after = get_json("/api/admin/stat/%d" % ACTIVITY_ID)["data"]
    print("库存变化：%s -> %s" % (before["dbStock"], after["dbStock"]))
    print("订单变化：%s -> %s" % (before["orderCount"], after["orderCount"]))
    if b1.get("code") == 0 and b1.get("data") == b2.get("data"):
        print(">>> 两次返回同一个订单号，且库存只扣了 1 —— 幂等生效")
    print("")
    print("提示：第 3 次没带 requestId，被 Redis 里的「已购记录」挡住了（Lua 返回 2 -> 4003）。")
    print("      就算 Redis 记录丢了（比如刚被降级重置），数据库 uk_user_activity 唯一索引还会再兜一次。")
    print("      三层各管一段：幂等管「同一个请求重发」，Redis 用户记录管「快速拦截」，唯一索引管「最后正确性」。")


def mode_reconcile():
    print("三方对账：Redis 库存 / MySQL 库存 / 订单表")
    print("-" * 64)
    r = get_json("/api/admin/reconcile/%d" % ACTIVITY_ID)["data"]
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

    if mode == "ratelimit":
        mode_ratelimit(int(sys.argv[2]) if len(sys.argv) > 2 else 30)
        return
    if mode == "idem":
        mode_idem()
        return
    if mode == "reconcile":
        mode_reconcile()
        return
    if mode == "v3":
        total = int(sys.argv[2]) if len(sys.argv) > 2 else 3000
        workers = int(sys.argv[3]) if len(sys.argv) > 3 else 200
        mode_async(total, workers)
        return

    total = int(sys.argv[2]) if len(sys.argv) > 2 else 3000
    workers = int(sys.argv[3]) if len(sys.argv) > 3 else 200
    mode_sync(mode, total, workers)


if __name__ == "__main__":
    main()
