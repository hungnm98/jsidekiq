package io.jsidekiq.core;

@FunctionalInterface
public interface JobHandler<T> {
    void handle(T payload) throws Exception;
}
