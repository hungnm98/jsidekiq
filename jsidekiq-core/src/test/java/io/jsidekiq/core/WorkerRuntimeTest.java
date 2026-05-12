package io.jsidekiq.core;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WorkerRuntimeTest {
    private final Instant now = Instant.parse("2026-05-13T00:00:00Z");
    private final Clock clock = Clock.fixed(now, ZoneOffset.UTC);
    private final JacksonJobSerializer serializer = new JacksonJobSerializer(new ObjectMapper());

    @Test
    void executesFetchedJobAndAcknowledgesSuccess() throws Exception {
        var backend = new FakeBackend();
        var latch = new CountDownLatch(1);
        var registry = new JobRegistry();
        registry.register(new RegisteredJob<>(SuccessJob.class, Payload.class, new SuccessJob(latch), "default", 3));
        backend.add(JobEnvelope.queued("jid-1", "default", SuccessJob.class.getName(),
                serializer.serialize(new Payload("ok")), 3, now));

        try (var runtime = runtime(backend, registry)) {
            runtime.start();
            assertTrue(latch.await(5, TimeUnit.SECONDS));
        }

        assertEquals(List.of("jid-1"), backend.acked);
    }

    @Test
    void failedJobIsSentToRetryWhenAttemptsRemain() throws Exception {
        var backend = new FakeBackend();
        var registry = new JobRegistry();
        registry.register(new RegisteredJob<>(FailingJob.class, Payload.class, new FailingJob(), "default", 3));
        backend.add(JobEnvelope.queued("jid-2", "default", FailingJob.class.getName(),
                serializer.serialize(new Payload("fail")), 3, now));

        try (var runtime = runtime(backend, registry)) {
            runtime.start();
            assertTrue(backend.failedLatch.await(5, TimeUnit.SECONDS));
        }

        assertEquals(FailureResult.RETRY, backend.failureResult);
        assertTrue(backend.retryAt.isPresent());
    }

    @Test
    void unavailableJobLockSkipsWithoutRunningHandler() throws Exception {
        var backend = new FakeBackend();
        var registry = new JobRegistry();
        var handled = new AtomicInteger();
        registry.register(new RegisteredJob<>(
                LockingJob.class,
                Payload.class,
                new LockingJob(handled),
                "default",
                3,
                JobLock.redis(payload -> "lock:" + payload.value(), Duration.ofMinutes(1))
        ));
        backend.add(JobEnvelope.queued("jid-3", "default", LockingJob.class.getName(),
                serializer.serialize(new Payload("same-key")), 3, now));

        try (var runtime = runtime(backend, registry, (key, ttl) -> new LockLease() {
            @Override
            public boolean acquired() {
                return false;
            }

            @Override
            public void close() {
            }
        })) {
            runtime.start();
            assertTrue(backend.skippedLatch.await(5, TimeUnit.SECONDS));
        }

        assertEquals(0, handled.get());
        assertEquals(List.of("jid-3"), backend.skipped);
        assertEquals("LOCKED:lock:same-key", backend.skipReason);
        assertEquals(null, backend.failureResult);
    }

    private WorkerRuntime runtime(FakeBackend backend, JobRegistry registry) {
        return runtime(backend, registry, new NoopJobLockBackend());
    }

    private WorkerRuntime runtime(FakeBackend backend, JobRegistry registry, JobLockBackend lockBackend) {
        return new WorkerRuntime(
                backend,
                registry,
                serializer,
                new SidekiqRetryPolicy(new SidekiqRetryPolicyTest.FixedRandom()),
                lockBackend,
                new WeightedQueueSelector(List.of(new QueueDefinition("default", 1))),
                clock,
                1,
                Duration.ofSeconds(30),
                Duration.ofMillis(10),
                Duration.ofSeconds(5)
        );
    }

    record Payload(String value) {
    }

    static final class SuccessJob implements JobHandler<Payload> {
        private final CountDownLatch latch;

        SuccessJob(CountDownLatch latch) {
            this.latch = latch;
        }

        @Override
        public void handle(Payload payload) {
            latch.countDown();
        }
    }

    static final class FailingJob implements JobHandler<Payload> {
        @Override
        public void handle(Payload payload) {
            throw new IllegalStateException("boom");
        }
    }

    static final class LockingJob implements JobHandler<Payload> {
        private final AtomicInteger handled;

        LockingJob(AtomicInteger handled) {
            this.handled = handled;
        }

        @Override
        public void handle(Payload payload) {
            handled.incrementAndGet();
        }
    }

    static final class FakeBackend implements JobBackend {
        private final Queue<JobEnvelope> jobs = new ArrayDeque<>();
        private final List<String> acked = new java.util.concurrent.CopyOnWriteArrayList<>();
        private final List<String> skipped = new java.util.concurrent.CopyOnWriteArrayList<>();
        private final CountDownLatch failedLatch = new CountDownLatch(1);
        private final CountDownLatch skippedLatch = new CountDownLatch(1);
        private volatile Optional<Instant> retryAt = Optional.empty();
        private volatile FailureResult failureResult;
        private volatile String skipReason;

        void add(JobEnvelope envelope) {
            jobs.add(envelope);
        }

        @Override
        public String enqueue(JobEnvelope envelope) {
            add(envelope);
            return envelope.jid();
        }

        @Override
        public String schedule(JobEnvelope envelope) {
            add(envelope);
            return envelope.jid();
        }

        @Override
        public synchronized Optional<FetchedJob> fetch(List<String> queues, String workerId, Instant now, Duration lease) {
            JobEnvelope envelope = jobs.poll();
            return envelope == null ? Optional.empty() : Optional.of(new FetchedJob(envelope.jid(), envelope));
        }

        @Override
        public void ackSuccess(String jid, String workerId, Instant now, boolean deleteOnSuccess) {
            acked.add(jid);
        }

        @Override
        public void skipLocked(String jid, String workerId, Instant now, String reason) {
            skipped.add(jid);
            skipReason = reason;
            skippedLatch.countDown();
        }

        @Override
        public FailureResult fail(String jid, String workerId, Instant now, Optional<Instant> retryAt, String error) {
            this.retryAt = retryAt;
            this.failureResult = retryAt.isPresent() ? FailureResult.RETRY : FailureResult.DEAD;
            failedLatch.countDown();
            return failureResult;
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
