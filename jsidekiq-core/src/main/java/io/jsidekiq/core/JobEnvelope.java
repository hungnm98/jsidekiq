package io.jsidekiq.core;

import java.time.Instant;
import java.util.Objects;

public record JobEnvelope(
        String jid,
        String queue,
        String handlerClass,
        String payloadJson,
        JobStatus status,
        int retryCount,
        int maxRetries,
        Instant createdAt,
        Instant enqueuedAt,
        Instant runAt,
        Instant startedAt,
        Instant finishedAt,
        Instant leaseUntil,
        String workerId,
        String lastError,
        Instant lastErrorAt
) {
    public JobEnvelope {
        Objects.requireNonNull(jid, "jid");
        Objects.requireNonNull(queue, "queue");
        Objects.requireNonNull(handlerClass, "handlerClass");
        Objects.requireNonNull(payloadJson, "payloadJson");
        Objects.requireNonNull(status, "status");
        Objects.requireNonNull(createdAt, "createdAt");
        if (maxRetries < 0) {
            throw new IllegalArgumentException("maxRetries must be >= 0");
        }
        if (retryCount < 0) {
            throw new IllegalArgumentException("retryCount must be >= 0");
        }
    }

    public static JobEnvelope queued(
            String jid,
            String queue,
            String handlerClass,
            String payloadJson,
            int maxRetries,
            Instant now
    ) {
        return new JobEnvelope(jid, queue, handlerClass, payloadJson, JobStatus.QUEUED, 0, maxRetries,
                now, now, null, null, null, null, null, null, null);
    }

    public static JobEnvelope scheduled(
            String jid,
            String queue,
            String handlerClass,
            String payloadJson,
            int maxRetries,
            Instant now,
            Instant runAt
    ) {
        return new JobEnvelope(jid, queue, handlerClass, payloadJson, JobStatus.SCHEDULED, 0, maxRetries,
                now, null, runAt, null, null, null, null, null, null);
    }
}
