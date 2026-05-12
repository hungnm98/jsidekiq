-- KEYS[1] = jobKey
-- KEYS[2] = processingKey
-- KEYS[3] = retryKey
-- KEYS[4] = deadKey
-- KEYS[5] = statsKey
-- ARGV[1] = jid
-- ARGV[2] = workerId
-- ARGV[3] = nowMillis
-- ARGV[4] = retryAtMillis or ''
-- ARGV[5] = error

if redis.call('HGET', KEYS[1], 'status') ~= 'PROCESSING' then
  return {err = 'INVALID_STATE'}
end
if redis.call('HGET', KEYS[1], 'workerId') ~= ARGV[2] then
  return {err = 'WORKER_MISMATCH'}
end

redis.call('ZREM', KEYS[2], ARGV[1])
redis.call('HSET', KEYS[1], 'lastError', ARGV[5], 'lastErrorAt', ARGV[3])
redis.call('HDEL', KEYS[1], 'workerId', 'leaseUntil')
redis.call('HINCRBY', KEYS[5], 'failed', 1)

if ARGV[4] ~= '' then
  redis.call('HINCRBY', KEYS[1], 'retryCount', 1)
  redis.call('HSET', KEYS[1], 'status', 'RETRY_SCHEDULED', 'runAt', ARGV[4])
  redis.call('ZADD', KEYS[3], ARGV[4], ARGV[1])
  redis.call('HINCRBY', KEYS[5], 'retried', 1)
  return 'RETRY'
else
  redis.call('HSET', KEYS[1], 'status', 'DEAD', 'finishedAt', ARGV[3])
  redis.call('ZADD', KEYS[4], ARGV[3], ARGV[1])
  redis.call('HINCRBY', KEYS[5], 'dead', 1)
  return 'DEAD'
end
