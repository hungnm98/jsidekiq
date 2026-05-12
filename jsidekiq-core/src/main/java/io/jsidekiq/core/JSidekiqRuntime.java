package io.jsidekiq.core;

import java.util.Objects;

public final class JSidekiqRuntime implements AutoCloseable {
    private final JobClient client;
    private final WorkerRuntime workerRuntime;
    private final SchedulerRuntime schedulerRuntime;
    private final Runnable afterClose;

    public JSidekiqRuntime(JobClient client, WorkerRuntime workerRuntime, SchedulerRuntime schedulerRuntime) {
        this(client, workerRuntime, schedulerRuntime, () -> {
        });
    }

    public JSidekiqRuntime(
            JobClient client,
            WorkerRuntime workerRuntime,
            SchedulerRuntime schedulerRuntime,
            Runnable afterClose
    ) {
        this.client = Objects.requireNonNull(client, "client");
        this.workerRuntime = Objects.requireNonNull(workerRuntime, "workerRuntime");
        this.schedulerRuntime = Objects.requireNonNull(schedulerRuntime, "schedulerRuntime");
        this.afterClose = Objects.requireNonNull(afterClose, "afterClose");
    }

    public JSidekiqRuntime start() {
        workerRuntime.start();
        schedulerRuntime.start();
        return this;
    }

    public JobClient client() {
        return client;
    }

    public WorkerRuntime workerRuntime() {
        return workerRuntime;
    }

    public SchedulerRuntime schedulerRuntime() {
        return schedulerRuntime;
    }

    @Override
    public void close() {
        try {
            schedulerRuntime.close();
        } finally {
            try {
                workerRuntime.close();
            } finally {
                afterClose.run();
            }
        }
    }
}
