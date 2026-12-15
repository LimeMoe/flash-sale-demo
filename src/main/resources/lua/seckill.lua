-- 秒杀扣减脚本：Redis 单线程执行，整段脚本是原子的，
-- 不会出现"两个人同时读到库存 1 都认为自己能买"的情况。
--
-- KEYS[1] = 库存 key        seckill:stock:{activityId}
-- KEYS[2] = 用户已购 hash    seckill:user:{activityId}
-- ARGV[1] = 本次购买数量
-- ARGV[2] = 每人限购数量
-- ARGV[3] = 用户 id
--
-- 返回：0=成功  1=库存不足  2=超过限购  -1=未预热

local stockKey = KEYS[1]
local userKey  = KEYS[2]
local qty      = tonumber(ARGV[1])
local limit    = tonumber(ARGV[2])
local userId   = ARGV[3]

local stock = redis.call('GET', stockKey)
if not stock then
    return -1
end

stock = tonumber(stock)
if stock < qty then
    return 1
end

local bought = tonumber(redis.call('HGET', userKey, userId) or '0')
if bought + qty > limit then
    return 2
end

redis.call('DECRBY', stockKey, qty)
redis.call('HINCRBY', userKey, userId, qty)
return 0
