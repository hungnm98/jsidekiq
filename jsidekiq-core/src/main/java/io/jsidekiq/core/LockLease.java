package io.jsidekiq.core;

public interface LockLease extends AutoCloseable {
    boolean acquired();

    @Override
    void close();
}
