package io.jsidekiq.core;

public enum JobStatus {
    QUEUED,
    SCHEDULED,
    PROCESSING,
    RETRY_SCHEDULED,
    DONE,
    SKIPPED,
    DEAD
}
