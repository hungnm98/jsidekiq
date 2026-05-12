package io.jsidekiq.core;

import java.time.Duration;

public interface JobLockBackend {
    LockLease tryAcquire(String key, Duration ttl);
}
