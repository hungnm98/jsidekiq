-- KEYS[1] = jobKey
-- KEYS[2] = processingKey
-- KEYS[3] = statsKey
-- ARGV[1] = jid
-- ARGV[2] = workerId
-- ARGV[3] = nowMillis
-- ARGV[4] = reason

if redis.call('HGET', KEYS[1], 'status') ~= 'PROCESSING' then
  return {err = 'INVALID_STATE'}
end
if redis.call('HGET', KEYS[1], 'workerId') ~= ARGV[2] then
  return {err = 'WORKER_MISMATCH'}
end

redis.call('ZREM', KEYS[2], ARGV[1])
redis.call('HSET', KEYS[1], 'status', 'SKIPPED', 'finishedAt', ARGV[3], 'lastError', ARGV[4], 'lastErrorAt', ARGV[3])
redis.call('HDEL', KEYS[1], 'workerId', 'leaseUntil')
redis.call('HINCRBY', KEYS[3], 'skipped', 1)

return 1
