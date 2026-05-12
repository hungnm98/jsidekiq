package io.jsidekiq.core;

import java.time.Duration;
import java.time.Instant;

public interface JobClient {
    <T> String enqueue(Class<? extends JobHandler<T>> handlerClass, T payload);

    <T> String performIn(Class<? extends JobHandler<T>> handlerClass, T payload, Duration delay);

    <T> String performAt(Class<? extends JobHandler<T>> handlerClass, T payload, Instant runAt);
}
