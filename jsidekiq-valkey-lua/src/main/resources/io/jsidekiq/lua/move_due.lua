-- KEYS[1] = source zset
-- KEYS[2] = statsKey
-- ARGV[1] = namespace
-- ARGV[2] = nowMillis
-- ARGV[3] = limit
-- ARGV[4] = expectedStatus
-- ARGV[5] = statsField

local jobs = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[2], 'LIMIT', 0, ARGV[3])

for i, jid in ipairs(jobs) do
  local jobKey = ARGV[1] .. ':job:' .. jid
  if redis.call('HGET', jobKey, 'status') == ARGV[4] then
    local queue = redis.call('HGET', jobKey, 'queue')
    if queue then
      redis.call('ZREM', KEYS[1], jid)
      redis.call('HSET', jobKey, 'status', 'QUEUED', 'enqueuedAt', ARGV[2])
      redis.call('RPUSH', ARGV[1] .. ':queue:' .. queue, jid)
      redis.call('HINCRBY', KEYS[2], ARGV[5], 1)
    end
  else
    redis.call('ZREM', KEYS[1], jid)
  end
end

return jobs
