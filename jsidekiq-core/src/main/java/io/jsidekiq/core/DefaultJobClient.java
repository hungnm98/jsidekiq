package io.jsidekiq.core;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

public final class DefaultJobClient implements JobClient {
    private final JobBackend backend;
    private final JobRegistry registry;
    private final JobSerializer serializer;
    private final Clock clock;

    public DefaultJobClient(JobBackend backend, JobRegistry registry, JobSerializer serializer, Clock clock) {
        this.backend = backend;
        this.registry = registry;
        this.serializer = serializer;
        this.clock = clock;
    }

    @Override
    public <T> String enqueue(Class<? extends JobHandler<T>> handlerClass, T payload) {
        RegisteredJob<T> job = registry.require(handlerClass);
        Instant now = clock.instant();
        return backend.enqueue(JobEnvelope.queued(
                UUID.randomUUID().toString(),
                job.queue(),
                handlerClass.getName(),
                serializer.serialize(payload),
                job.maxRetries(),
                now
        ));
    }

    @Override
    public <T> String performIn(Class<? extends JobHandler<T>> handlerClass, T payload, Duration delay) {
        return performAt(handlerClass, payload, clock.instant().plus(delay));
    }

    @Override
    public <T> String performAt(Class<? extends JobHandler<T>> handlerClass, T payload, Instant runAt) {
        RegisteredJob<T> job = registry.require(handlerClass);
        Instant now = clock.instant();
        return backend.schedule(JobEnvelope.scheduled(
                UUID.randomUUID().toString(),
                job.queue(),
                handlerClass.getName(),
                serializer.serialize(payload),
                job.maxRetries(),
                now,
                runAt
        ));
    }
}
