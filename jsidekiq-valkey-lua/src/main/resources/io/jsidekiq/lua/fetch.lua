-- KEYS[1..n-1] = queue keys
-- KEYS[n] = processingKey
-- ARGV[1] = namespace
-- ARGV[2] = nowMillis
-- ARGV[3] = leaseUntilMillis
-- ARGV[4] = workerId

for i = 1, (#KEYS - 1) do
  local queueKey = KEYS[i]
  local jid = redis.call('LPOP', queueKey)
  if jid then
    local jobKey = ARGV[1] .. ':job:' .. jid
    local status = redis.call('HGET', jobKey, 'status')
    if status == 'QUEUED' then
      redis.call('HSET', jobKey,
        'status', 'PROCESSING',
        'startedAt', ARGV[2],
        'leaseUntil', ARGV[3],
        'workerId', ARGV[4]
      )
      redis.call('ZADD', KEYS[#KEYS], ARGV[3], jid)
      return jid
    end
  end
end

return nil
