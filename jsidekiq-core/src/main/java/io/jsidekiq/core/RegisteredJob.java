package io.jsidekiq.core;

public record RegisteredJob<T>(
        Class<? extends JobHandler<T>> handlerClass,
        Class<T> payloadType,
        JobHandler<T> handler,
        String queue,
        int maxRetries
) {
}
