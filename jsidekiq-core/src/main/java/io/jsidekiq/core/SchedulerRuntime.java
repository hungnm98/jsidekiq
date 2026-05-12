package io.jsidekiq.core;

import java.time.Clock;
import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public final class SchedulerRuntime implements AutoCloseable {
    private final JobBackend backend;
    private final Clock clock;
    private final Duration pollInterval;
    private final int batchSize;
    private ScheduledExecutorService executor;

    public SchedulerRuntime(JobBackend backend, Clock clock, Duration pollInterval, int batchSize) {
        this.backend = backend;
        this.clock = clock;
        this.pollInterval = pollInterval;
        this.batchSize = batchSize;
    }

    public void start() {
        if (executor != null) {
            return;
        }
        executor = Executors.newSingleThreadScheduledExecutor(r -> Thread.ofPlatform()
                .name("jsidekiq-scheduler")
                .unstarted(r));
        executor.scheduleWithFixedDelay(this::tick, 0, pollInterval.toMillis(), TimeUnit.MILLISECONDS);
    }

    public void tick() {
        var now = clock.instant();
        backend.moveDueScheduled(now, batchSize);
        backend.moveDueRetries(now, batchSize);
        backend.requeueStuck(now, batchSize);
    }

    @Override
    public void close() {
        if (executor != null) {
            executor.shutdownNow();
        }
    }
}
