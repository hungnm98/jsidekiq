-- KEYS[1] = jobKey
-- KEYS[2] = scheduleKey
-- KEYS[3] = queuesKey
-- KEYS[4] = statsKey
-- ARGV[1] = jid
-- ARGV[2] = queue
-- ARGV[3] = handlerClass
-- ARGV[4] = payloadJson
-- ARGV[5] = maxRetries
-- ARGV[6] = nowMillis
-- ARGV[7] = runAtMillis

if redis.call('EXISTS', KEYS[1]) == 1 then
  return {err = 'JOB_EXISTS'}
end

redis.call('HSET', KEYS[1],
  'jid', ARGV[1],
  'queue', ARGV[2],
  'handlerClass', ARGV[3],
  'payloadJson', ARGV[4],
  'status', 'SCHEDULED',
  'retryCount', 0,
  'maxRetries', ARGV[5],
  'createdAt', ARGV[6],
  'runAt', ARGV[7]
)
redis.call('ZADD', KEYS[2], ARGV[7], ARGV[1])
redis.call('SADD', KEYS[3], ARGV[2])
redis.call('HINCRBY', KEYS[4], 'scheduled', 1)
return ARGV[1]
