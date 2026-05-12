package io.jsidekiq.core;

import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;

public final class JobLock<T> {
    private static final JobLock<?> NONE = new JobLock<>(payload -> Optional.empty(), Duration.ZERO);

    private final Function<T, Optional<String>> keyFunction;
    private final Duration ttl;

    private JobLock(Function<T, Optional<String>> keyFunction, Duration ttl) {
        this.keyFunction = keyFunction;
        this.ttl = ttl;
    }

    @SuppressWarnings("unchecked")
    public static <T> JobLock<T> none() {
        return (JobLock<T>) NONE;
    }

    public static <T> JobLock<T> redis(Function<T, String> keyFunction, Duration ttl) {
        Objects.requireNonNull(keyFunction, "keyFunction");
        Objects.requireNonNull(ttl, "ttl");
        if (ttl.isZero() || ttl.isNegative()) {
            throw new IllegalArgumentException("lock ttl must be positive");
        }
        return new JobLock<>(payload -> Optional.ofNullable(keyFunction.apply(payload)), ttl);
    }

    public Optional<String> key(T payload) {
        return keyFunction.apply(payload);
    }

    public Duration ttl() {
        return ttl;
    }
}
