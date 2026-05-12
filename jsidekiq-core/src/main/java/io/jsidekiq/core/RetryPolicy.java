package io.jsidekiq.core;

import java.time.Duration;
import java.util.Optional;

public interface RetryPolicy {
    Optional<Duration> nextDelay(int retryCount, int maxRetries);
}
