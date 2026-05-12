package io.jsidekiq.core;

import java.time.Duration;

public final class NoopJobLockBackend implements JobLockBackend {
    @Override
    public LockLease tryAcquire(String key, Duration ttl) {
        return new LockLease() {
            @Override
            public boolean acquired() {
                return true;
            }

            @Override
            public void close() {
            }
        };
    }
}
