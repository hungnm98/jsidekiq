package io.jsidekiq.core;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public final class JobRegistry {
    private final Map<String, RegisteredJob<?>> jobs = new ConcurrentHashMap<>();

    public <T> void register(RegisteredJob<T> job) {
        jobs.put(job.handlerClass().getName(), job);
    }

    @SuppressWarnings("unchecked")
    public <T> RegisteredJob<T> require(Class<? extends JobHandler<T>> handlerClass) {
        return (RegisteredJob<T>) require(handlerClass.getName());
    }

    public RegisteredJob<?> require(String handlerClass) {
        RegisteredJob<?> job = jobs.get(handlerClass);
        if (job == null) {
            throw new MissingJobHandlerException("No job handler registered for " + handlerClass);
        }
        return job;
    }
}
