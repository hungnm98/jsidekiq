package io.jsidekiq.core;

public record RegisteredJob<T>(
        Class<? extends JobHandler<T>> handlerClass,
        Class<T> payloadType,
        JobHandler<T> handler,
        String queue,
        int maxRetries,
        JobLock<T> lock
) {
    public RegisteredJob(
            Class<? extends JobHandler<T>> handlerClass,
            Class<T> payloadType,
            JobHandler<T> handler,
            String queue,
            int maxRetries
    ) {
        this(handlerClass, payloadType, handler, queue, maxRetries, JobLock.none());
    }

    public RegisteredJob {
        if (lock == null) {
            lock = JobLock.none();
        }
    }
}
