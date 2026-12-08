-- KEYS[1]: 频控 ZSet Key，例如 "pulse:rl:user:{templateCode}:{receiver}"
-- ARGV[1]: 当前时间戳（毫秒 nowMs）
-- ARGV[2]: 短滑动窗口大小（毫秒 windowMs，例如 60000 表示 60 秒）
-- ARGV[3]: 短窗口内允许最大发送次数（maxCount，例如 1；<= 0 表示不限制短窗口）
-- ARGV[4]: 24 小时窗口内允许最大发送次数（dailyMax，例如 10；<= 0 表示不限制日上限）
-- ARGV[5]: 本次请求的唯一成员标识（member，如 "nowMs:uuid"，防止同一毫秒并发请求被 ZADD 覆盖！）
-- ARGV[6]: 日上限窗口大小（毫秒 dailyWindowMs，生产默认 86400000，测试可传短值如 3000 验证滑窗恢复）
--
-- 返回值约定：
--   1  = 放行（已原子写入本次记录并刷新 PEXPIRE）
--   0  = 触发短窗口频控拦截（不写入 ZADD，避免污染计数与内存膨胀）
--  -1  = 触发 24h 日上限拦截（不写入 ZADD）
--
-- 核心实现步骤（注意 Lua 中 ARGV 都是字符串，数值运算前必须 tonumber(...) 转换）：
-- 1. 解析入参：nowMs, windowMs, maxCount, dailyMax, member, dailyWindowMs
local nowMs         = tonumber(ARGV[1])
local windowMs      = tonumber(ARGV[2])
local maxCount      = tonumber(ARGV[3])
local dailyMax      = tonumber(ARGV[4])
local member        = ARGV[5]
local dailyWindowMs = tonumber(ARGV[6])

local nowMsInt = math.floor(nowMs)
local function fmtInt(n)
    return string.format('%.0f', math.floor(n))
end

local key = KEYS[1]

-- 2. 计算需要保留的最大窗口 maxWindowMs（取 windowMs 与 dailyWindowMs 的较大值，若 dailyMax <= 0 则取 windowMs）
local maxWindowMs = 0
if maxCount > 0 and windowMs > 0 then maxWindowMs = windowMs end
if dailyMax > 0 and dailyWindowMs > maxWindowMs then maxWindowMs = dailyWindowMs end
if maxWindowMs <= 0 then return 1 end

-- 3. ZREMRANGEBYSCORE KEYS[1] 0 (nowMs - maxWindowMs) 清理彻底过期的历史记录
redis.call('ZREMRANGEBYSCORE', key, 0, fmtInt(nowMsInt - maxWindowMs))

-- 4. 短窗口校验（当 maxCount > 0 且 windowMs > 0）：
--    用 ZCOUNT KEYS[1] (nowMs - windowMs) nowMs 统计短窗口内次数，若 >= maxCount 直接 return 0
if maxCount > 0 and windowMs > 0 then
    local shortCnt = redis.call(
            'ZCOUNT', key,
            '(' .. fmtInt(nowMsInt - windowMs),
            fmtInt(nowMsInt)
    )
    if shortCnt >= maxCount then
        return 0
    end
end

-- 5. 日上限校验（当 dailyMax > 0 且 dailyWindowMs > 0）：
--    用 ZCOUNT KEYS[1] (nowMs - dailyWindowMs) nowMs 统计日窗口内次数，若 >= dailyMax 直接 return -1
if dailyMax > 0 and dailyWindowMs > 0 then
    local dailyCnt = redis.call(
            'ZCOUNT', key,
            '(' .. fmtInt(nowMsInt - dailyWindowMs),
            fmtInt(nowMsInt)
    )
    if dailyCnt >= dailyMax then
        return -1  -- 日上限拦截，不写入 ZADD
    end
end

-- 6. 两关全通过：ZADD KEYS[1] nowMs member 写入本次记录，PEXPIRE KEYS[1] (maxWindowMs + 60000)，最后 return 1
redis.call('ZADD', key, fmtInt(nowMsInt), member)
redis.call('PEXPIRE', key, fmtInt(maxWindowMs + 60000))
return 1
