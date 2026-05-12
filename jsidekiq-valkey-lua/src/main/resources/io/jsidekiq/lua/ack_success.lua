-- KEYS[1] = jobKey
-- KEYS[2] = processingKey
-- KEYS[3] = statsKey
-- ARGV[1] = jid
-- ARGV[2] = workerId
-- ARGV[3] = nowMillis
-- ARGV[4] = deleteOnSuccess

if redis.call('HGET', KEYS[1], 'status') ~= 'PROCESSING' then
  return {err = 'INVALID_STATE'}
end
if redis.call('HGET', KEYS[1], 'workerId') ~= ARGV[2] then
  return {err = 'WORKER_MISMATCH'}
end

redis.call('ZREM', KEYS[2], ARGV[1])
redis.call('HINCRBY', KEYS[3], 'processed', 1)

if ARGV[4] == 'true' then
  redis.call('DEL', KEYS[1])
else
  redis.call('HSET', KEYS[1], 'status', 'DONE', 'finishedAt', ARGV[3])
  redis.call('HDEL', KEYS[1], 'workerId', 'leaseUntil')
end

return 1
