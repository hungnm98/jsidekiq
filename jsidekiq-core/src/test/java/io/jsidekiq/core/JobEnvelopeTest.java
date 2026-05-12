package io.jsidekiq.core;

import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class JobEnvelopeTest {
    private final Instant now = Instant.parse("2026-05-13T00:00:00Z");

    @Test
    void queuedFactorySetsReadyFields() {
        JobEnvelope envelope = JobEnvelope.queued("jid-1", "default", "Job", "{}", 3, now);

        assertEquals(JobStatus.QUEUED, envelope.status());
        assertEquals(0, envelope.retryCount());
        assertEquals(now, envelope.createdAt());
        assertEquals(now, envelope.enqueuedAt());
    }

    @Test
    void scheduledFactorySetsRunAtWithoutEnqueuedAt() {
        Instant runAt = now.plusSeconds(60);

        JobEnvelope envelope = JobEnvelope.scheduled("jid-1", "default", "Job", "{}", 3, now, runAt);

        assertEquals(JobStatus.SCHEDULED, envelope.status());
        assertEquals(runAt, envelope.runAt());
        assertEquals(null, envelope.enqueuedAt());
    }

    @Test
    void rejectsNegativeRetryValues() {
        assertThrows(IllegalArgumentException.class, () ->
                new JobEnvelope("jid", "default", "Job", "{}", JobStatus.QUEUED, -1, 3,
                        now, now, null, null, null, null, null, null, null));
        assertThrows(IllegalArgumentException.class, () ->
                JobEnvelope.queued("jid", "default", "Job", "{}", -1, now));
    }
}
