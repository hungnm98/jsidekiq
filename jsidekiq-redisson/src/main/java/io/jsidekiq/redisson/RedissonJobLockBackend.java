package io.jsidekiq.redisson;

import io.jsidekiq.core.JobLockBackend;
import io.jsidekiq.core.LockLease;
import org.redisson.api.RedissonClient;
import org.redisson.client.codec.StringCodec;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

public final class RedissonJobLockBackend implements JobLockBackend {
    private static final String RELEASE_SCRIPT = """
            if redis.call('GET', KEYS[1]) == ARGV[1] then
              return redis.call('DEL', KEYS[1])
            end
            return 0
            """;

    private final RedissonClient redisson;
    private final String namespace;

    public RedissonJobLockBackend(RedissonClient redisson, String namespace) {
        this.redisson = redisson;
        this.namespace = namespace;
    }

    @Override
    public LockLease tryAcquire(String key, Duration ttl) {
        String redisKey = namespace + ":lock:" + key;
        String token = UUID.randomUUID().toString();
        boolean acquired = redisson.<String>getBucket(redisKey, StringCodec.INSTANCE).setIfAbsent(token, ttl);
        return new RedisLockLease(redisson, redisKey, token, acquired);
    }

    private record RedisLockLease(RedissonClient redisson, String key, String token, boolean acquired) implements LockLease {
        @Override
        public void close() {
            if (!acquired) {
                return;
            }
            redisson.getScript(StringCodec.INSTANCE).eval(
                    org.redisson.api.RScript.Mode.READ_WRITE,
                    RELEASE_SCRIPT,
                    org.redisson.api.RScript.ReturnType.LONG,
                    List.of(key),
                    token
            );
        }
    }
}
