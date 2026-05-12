package io.jsidekiq.core;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

class DefaultJobClientTest {
    private final Instant now = Instant.parse("2026-05-13T00:00:00Z");
    private final JacksonJobSerializer serializer = new JacksonJobSerializer(new ObjectMapper());
    private final CapturingBackend backend = new CapturingBackend();
    private final JobRegistry registry = new JobRegistry();
    private final DefaultJobClient client = new DefaultJobClient(
            backend,
            registry,
            serializer,
            Clock.fixed(now, ZoneOffset.UTC)
    );

    @Test
    void enqueueBuildsQueuedEnvelopeFromRegistration() {
        registry.register(new RegisteredJob<>(TestJob.class, Payload.class, new TestJob(), "mailers", 5));

        String jid = client.enqueue(TestJob.class, new Payload("u1"));

        JobEnvelope envelope = backend.enqueued;
        assertEquals(jid, envelope.jid());
        assertEquals("mailers", envelope.queue());
        assertEquals(TestJob.class.getName(), envelope.handlerClass());
        assertEquals(JobStatus.QUEUED, envelope.status());
        assertEquals(5, envelope.maxRetries());
        assertEquals(now, envelope.createdAt());
        assertEquals(now, envelope.enqueuedAt());
        assertEquals(new Payload("u1"), serializer.deserialize(envelope.payloadJson(), Payload.class));
    }

    @Test
    void performInBuildsScheduledEnvelopeWithDelay() {
        registry.register(new RegisteredJob<>(TestJob.class, Payload.class, new TestJob(), "default", 3));

        client.performIn(TestJob.class, new Payload("u2"), Duration.ofMinutes(5));

        assertNotNull(backend.scheduled.jid());
        assertEquals(JobStatus.SCHEDULED, backend.scheduled.status());
        assertEquals(now, backend.scheduled.createdAt());
        assertEquals(now.plus(Duration.ofMinutes(5)), backend.scheduled.runAt());
    }

    record Payload(String userId) {
    }

    static final class TestJob implements JobHandler<Payload> {
        @Override
        public void handle(Payload payload) {
        }
    }

    static final class CapturingBackend implements JobBackend {
        private JobEnvelope enqueued;
        private JobEnvelope scheduled;

        @Override
        public String enqueue(JobEnvelope envelope) {
            enqueued = envelope;
            return envelope.jid();
        }

        @Override
        public String schedule(JobEnvelope envelope) {
            scheduled = envelope;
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
            return List.of();
        }

        @Override
        public List<String> moveDueRetries(Instant now, int limit) {
            return List.of();
        }

        @Override
        public List<String> requeueStuck(Instant now, int limit) {
            return List.of();
        }

        @Override
        public Optional<JobEnvelope> load(String jid) {
            return Optional.empty();
        }
    }
}
