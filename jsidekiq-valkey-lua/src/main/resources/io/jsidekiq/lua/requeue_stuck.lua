-- KEYS[1] = processingKey
-- KEYS[2] = statsKey
-- ARGV[1] = namespace
-- ARGV[2] = nowMillis
-- ARGV[3] = limit

local jobs = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[2], 'LIMIT', 0, ARGV[3])

for i, jid in ipairs(jobs) do
  local jobKey = ARGV[1] .. ':job:' .. jid
  if redis.call('HGET', jobKey, 'status') == 'PROCESSING' then
    local queue = redis.call('HGET', jobKey, 'queue')
    if queue then
      redis.call('ZREM', KEYS[1], jid)
      redis.call('HSET', jobKey, 'status', 'QUEUED', 'enqueuedAt', ARGV[2])
      redis.call('HDEL', jobKey, 'workerId', 'leaseUntil')
      redis.call('RPUSH', ARGV[1] .. ':queue:' .. queue, jid)
      redis.call('HINCRBY', KEYS[2], 'stuck_requeued', 1)
    end
  else
    redis.call('ZREM', KEYS[1], jid)
  end
end

return jobs
