local layout = redis.pcall('GET', KEYS[4])
if type(layout) == 'table' then return {-3, layout.err} end
if layout and layout ~= '1' then return {-2, layout} end

for i, expected in ipairs({'hash', 'set', 'zset'}) do
    local found = redis.call('TYPE', KEYS[i]).ok
    if found ~= 'none' and found ~= expected then
        return redis.error_reply('ERR a key that must be a ' .. expected .. ' is a ' .. found)
    end
end

local stored = redis.call('HGET', KEYS[1], '__meta')
if stored and stored ~= ARGV[4] then
    local ok, old = pcall(cjson.decode, stored)
    if not ok or type(old) ~= 'table' then return -1 end
    local new = cjson.decode(ARGV[4])
    for _, member in ipairs({'labelNames', 'buckets'}) do
        local a, b = type(old[member]) == 'table' and old[member] or {}, new[member] or {}
        if #a ~= #b then return -1 end
        for i = 1, #a do if a[i] ~= b[i] then return -1 end end
    end
end

local limit = tonumber(ARGV[1])
if limit > 0 and not redis.call('ZSCORE', KEYS[3], ARGV[3])
    and redis.call('ZCARD', KEYS[3]) >= limit then return 0 end

local fields, old = {}, {}
for i = 5, #ARGV, 2 do fields[#fields + 1] = ARGV[i] end
for i, field in ipairs(fields) do
    old[i] = redis.call('HGET', KEYS[1], field)
    local command = i == 1 and 'HINCRBYFLOAT' or 'HINCRBY'
    local reply = redis.pcall(command, KEYS[1], field, ARGV[4 + 2 * i])
    if type(reply) == 'table' and reply.err then
        for j = 1, i - 1 do
            if old[j] then
                redis.call('HSET', KEYS[1], fields[j], old[j])
            else
                redis.call('HDEL', KEYS[1], fields[j])
            end
        end
        return redis.error_reply(reply.err)
    end
end

redis.call('ZADD', KEYS[3], ARGV[2], ARGV[3])
redis.call('HSETNX', KEYS[1], '__meta', ARGV[4])
redis.call('SADD', KEYS[2], KEYS[1])
redis.call('SETNX', KEYS[4], '1')
return 1
