local capacity   = tonumber(ARGV[1])
local refillRate = tonumber(ARGV[2])
local nowMs      = tonumber(ARGV[3])
local requested  = tonumber(ARGV[4])
local ttlMs      = tonumber(ARGV[5])

-- 1. 参数兜底：不限流 / 非法请求一律直接放行
if not capacity or not refillRate or not nowMs or not requested then
    return 1
end
if capacity <= 0 or refillRate <= 0 or requested <= 0 then
    return 1
end

-- 2. 读取当前桶状态（不存在字段 HMGET 返回 false）
local data         = redis.call('HMGET', KEYS[1], 'tokens', 'last_refill_ms')
local tokens       = data[1]
local lastRefillMs = data[2]

-- 3. 冷启动初始化：任一字段缺失即以满桶 + 当前时间起步
if not tokens or not lastRefillMs then
    tokens       = capacity
    lastRefillMs = nowMs
else
    tokens       = tonumber(tokens)
    lastRefillMs = tonumber(lastRefillMs)
end

-- 4. 懒惰补充：按时间差匀速补令牌，封顶不超过 capacity（防时钟回拨）
local elapsedMs = math.max(0, nowMs - lastRefillMs)
local added     = (elapsedMs / 1000.0) * refillRate
tokens          = math.min(capacity, tokens + added)

-- 5. 令牌不足直接拒绝：不回写 Hash（避免写放大与浮点累计误差）
if tokens < requested then
    return 0
end

-- 足够则原子扣减并回写（单调推进 last_refill_ms，防止时钟回拨将其改小导致后续多补令牌；13 位毫秒走 %.0f 防 32 位溢出）
tokens = tokens - requested
local nextRefillMs = math.max(lastRefillMs, nowMs)

redis.call('HSET', KEYS[1],
        'tokens',         string.format('%.6f', tokens),
        'last_refill_ms', string.format('%.0f', math.floor(nextRefillMs)))

if ttlMs and ttlMs > 0 then
    redis.call('PEXPIRE', KEYS[1], string.format('%.0f', math.floor(ttlMs)))
end

return 1
