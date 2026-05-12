package io.jsidekiq.core;

import java.time.Duration;
import java.util.Optional;
import java.util.random.RandomGenerator;

public final class SidekiqRetryPolicy implements RetryPolicy {
    private final RandomGenerator random;

    public SidekiqRetryPolicy(RandomGenerator random) {
        this.random = random;
    }

    @Override
    public Optional<Duration> nextDelay(int retryCount, int maxRetries) {
        if (retryCount >= maxRetries) {
            return Optional.empty();
        }
        long delaySeconds = (long) Math.pow(retryCount + 1, 4)
                + 15
                + random.nextLong(30) * (retryCount + 1L);
        return Optional.of(Duration.ofSeconds(delaySeconds));
    }
}
