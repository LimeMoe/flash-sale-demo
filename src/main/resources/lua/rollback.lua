-- 原子回滚 Redis 扣减的库存与用户已购计数。
-- 当用户已购计数归零时直接删除 hash field，避免残留 0 值干扰对账。
--
-- KEYS[1] = 库存 key        seckill:stock:{activityId}
-- KEYS[2] = 用户已购 hash    seckill:user:{activityId}
-- ARGV[1] = 回滚数量
-- ARGV[2] = 用户 id

local stockKey = KEYS[1]
local userKey  = KEYS[2]
local qty      = tonumber(ARGV[1])
local userId   = ARGV[2]

if redis.call('EXISTS', stockKey) == 1 then
    redis.call('INCRBY', stockKey, qty)
end

local raw = redis.call('HGET', userKey, userId)
if raw then
    local bought = tonumber(raw)
    if bought == nil or bought <= qty then
        redis.call('HDEL', userKey, userId)
    else
        redis.call('HINCRBY', userKey, userId, -qty)
    end
end

return 0
