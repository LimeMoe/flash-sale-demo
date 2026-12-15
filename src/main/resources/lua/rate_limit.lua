--[[
  令牌桶限流。整个「读令牌 -> 补令牌 -> 扣令牌 -> 写回」在 Redis 里一次执行完，
  中间不会被别的请求插进来，所以多个实例同时限流也不会算错。

  KEYS[1] = 桶的 key（hash 结构，里面存 tokens / ts 两个字段）
  ARGV[1] = 桶容量 capacity      —— 允许多大的瞬时突发
  ARGV[2] = 每秒补充多少令牌 rate —— 也就是长期平均 QPS 的上限
  ARGV[3] = 当前毫秒时间戳
  ARGV[4] = 本次要取几个令牌（秒杀接口固定取 1）

  返回：1 = 放行，0 = 被限流
]]

local capacity = tonumber(ARGV[1])
local rate     = tonumber(ARGV[2])
local now      = tonumber(ARGV[3])
local want     = tonumber(ARGV[4])

if capacity == nil or rate == nil or rate <= 0 then
    -- 参数配错时放行，不要把业务直接打死
    return 1
end

local bucket = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(bucket[1])
local ts     = tonumber(bucket[2])

if tokens == nil then
    -- 桶还不存在：装满令牌，从这一刻开始算
    tokens = capacity
    ts = now
end

-- 按流逝的时间补令牌，但不超过容量
local elapsed = now - ts
if elapsed < 0 then elapsed = 0 end
tokens = tokens + elapsed * rate / 1000
if tokens > capacity then tokens = capacity end

local pass = 0
if tokens >= want then
    tokens = tokens - want
    pass = 1
end

redis.call('HMSET', KEYS[1], 'tokens', tostring(tokens), 'ts', tostring(now))
-- 桶闲置一段时间后自动消失，不然每个用户一个 key 会把 Redis 撑爆
redis.call('PEXPIRE', KEYS[1], math.ceil(capacity / rate * 1000) + 1000)

return pass
