package io.jsidekiq.core;

import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;

class SchedulerRuntimeTest {
    @Test
    void tickMovesScheduledRetriesAndStuckJobs() {
        var backend = new CountingBackend();
        var runtime = new SchedulerRuntime(
                backend,
                Clock.fixed(Instant.parse("2026-05-13T00:00:00Z"), ZoneOffset.UTC),
                Duration.ofSeconds(1),
                25
        );

        runtime.tick();

        assertEquals(1, backend.scheduled.get());
        assertEquals(1, backend.retries.get());
        assertEquals(1, backend.stuck.get());
        assertEquals(25, backend.limit);
    }

    static final class CountingBackend implements JobBackend {
        private final AtomicInteger scheduled = new AtomicInteger();
        private final AtomicInteger retries = new AtomicInteger();
        private final AtomicInteger stuck = new AtomicInteger();
        private volatile int limit;

        @Override
        public String enqueue(JobEnvelope envelope) {
            return envelope.jid();
        }

        @Override
        public String schedule(JobEnvelope envelope) {
            return envelope.jid();
        }

        @Override
        public Optional<FetchedJob> fetch(List<String> queues, String workerId, Instant now, Duration lease) {
            return Optional.empty();
        }

        @Override
        public void ackSuccess(String jid, String workerId, Instant now, boolean deleteOnSuccess) {
        }

        @Override
        public void skipLocked(String jid, String workerId, Instant now, String reason) {
        }

        @Override
        public FailureResult fail(String jid, String workerId, Instant now, Optional<Instant> retryAt, String error) {
            return FailureResult.DEAD;
        }

        @Override
        public List<String> moveDueScheduled(Instant now, int limit) {
            this.limit = limit;
            scheduled.incrementAndGet();
            return List.of();
        }

        @Override
        public List<String> moveDueRetries(Instant now, int limit) {
            retries.incrementAndGet();
            return List.of();
        }

        @Override
        public List<String> requeueStuck(Instant now, int limit) {
            stuck.incrementAndGet();
            return List.of();
        }

        @Override
        public Optional<JobEnvelope> load(String jid) {
            return Optional.empty();
        }
    }
}
