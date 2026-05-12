package io.jsidekiq.redisson;

import io.jsidekiq.core.FailureResult;
import io.jsidekiq.core.JobEnvelope;
import io.jsidekiq.core.JobStatus;
import io.jsidekiq.redis.ScriptReturnType;
import io.jsidekiq.test.ValkeyContainer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.redisson.Redisson;
import org.redisson.api.RedissonClient;
import org.redisson.config.Config;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Testcontainers
class RedissonJobBackendTest {
    @Container
    static final ValkeyContainer VALKEY = new ValkeyContainer();

    private final RedissonClient redisson = Redisson.create(config());
    private final RedissonJobBackend backend = new RedissonJobBackend(redisson, "jsidekiq:test:" + System.nanoTime());

    @AfterEach
    void shutdown() {
        redisson.shutdown();
    }

    @Test
    void enqueueFetchAndAckJob() {
        Instant now = Instant.parse("2026-05-13T00:00:00Z");
        backend.enqueue(JobEnvelope.queued("jid-1", "default", "ExampleJob", "{}", 10, now));

        var fetched = backend.fetch(List.of("default"), "worker-1", now, Duration.ofMinutes(5)).orElseThrow();

        assertEquals("jid-1", fetched.jid());
        assertEquals(JobStatus.PROCESSING, fetched.envelope().status());

        backend.ackSuccess("jid-1", "worker-1", now.plusSeconds(1), true);

        assertTrue(backend.load("jid-1").isEmpty());
    }

    @Test
    void ackCanKeepSuccessfulJobForInspection() {
        Instant now = Instant.parse("2026-05-13T00:00:00Z");
        backend.enqueue(JobEnvelope.queued("jid-keep", "default", "ExampleJob", "{}", 10, now));
        backend.fetch(List.of("default"), "worker-1", now, Duration.ofMinutes(5)).orElseThrow();

        backend.ackSuccess("jid-keep", "worker-1", now.plusSeconds(1), false);

        JobEnvelope envelope = backend.load("jid-keep").orElseThrow();
        assertEquals(JobStatus.DONE, envelope.status());
        assertEquals(now.plusSeconds(1), envelope.finishedAt());
    }

    @Test
    void ackRejectsWrongWorker() {
        Instant now = Instant.parse("2026-05-13T00:00:00Z");
        backend.enqueue(JobEnvelope.queued("jid-wrong-worker", "default", "ExampleJob", "{}", 10, now));
        backend.fetch(List.of("default"), "worker-1", now, Duration.ofMinutes(5)).orElseThrow();

        assertThrows(RuntimeException.class, () ->
                backend.ackSuccess("jid-wrong-worker", "worker-2", now.plusSeconds(1), true));
        assertEquals(JobStatus.PROCESSING, backend.load("jid-wrong-worker").orElseThrow().status());
    }

    @Test
    void skipLockedRejectsWrongWorker() {
        Instant now = Instant.parse("2026-05-13T00:00:00Z");
        backend.enqueue(JobEnvelope.queued("jid-skip-wrong-worker", "default", "ExampleJob", "{}", 10, now));
        backend.fetch(List.of("default"), "worker-1", now, Duration.ofMinutes(5)).orElseThrow();

        assertThrows(RuntimeException.class, () ->
                backend.skipLocked("jid-skip-wrong-worker", "worker-2", now.plusSeconds(1), "LOCKED:example"));
        assertEquals(JobStatus.PROCESSING, backend.load("jid-skip-wrong-worker").orElseThrow().status());
    }

    @Test
    void skipLockedMarksJobAsSkipped() {
        Instant now = Instant.parse("2026-05-13T00:00:00Z");
        backend.enqueue(JobEnvelope.queued("jid-skip-lock", "default", "ExampleJob", "{}", 10, now));
        backend.fetch(List.of("default"), "worker-1", now, Duration.ofMinutes(5)).orElseThrow();

        backend.skipLocked("jid-skip-lock", "worker-1", now.plusSeconds(1), "LOCKED:example");

        JobEnvelope envelope = backend.load("jid-skip-lock").orElseThrow();
        assertEquals(JobStatus.SKIPPED, envelope.status());
        assertEquals("LOCKED:example", envelope.lastError());
        assertEquals(now.plusSeconds(1), envelope.finishedAt());
    }

    @Test
    void failRejectsJobThatIsNotProcessing() {
        Instant now = Instant.parse("2026-05-13T00:00:00Z");
        backend.enqueue(JobEnvelope.queued("jid-not-processing", "default", "ExampleJob", "{}", 10, now));

        assertThrows(RuntimeException.class, () ->
                backend.fail("jid-not-processing", "worker-1", now, Optional.empty(), "boom"));
        assertEquals(JobStatus.QUEUED, backend.load("jid-not-processing").orElseThrow().status());
    }

    @Test
    void loadReturnsEmptyForMissingJob() {
        assertTrue(backend.load("missing").isEmpty());
    }

    @Test
    void scriptExecutorMapsBooleanReturnType() {
        var executor = new RedissonScriptExecutor(redisson);

        assertEquals(Boolean.TRUE, executor.eval("return true", List.of(), List.of(), ScriptReturnType.BOOLEAN));
    }

    @Test
    void duplicateJidIsRejected() {
        Instant now = Instant.parse("2026-05-13T00:00:00Z");
        backend.enqueue(JobEnvelope.queued("jid-duplicate", "default", "ExampleJob", "{}", 10, now));

        assertThrows(RuntimeException.class, () ->
                backend.enqueue(JobEnvelope.queued("jid-duplicate", "default", "ExampleJob", "{}", 10, now)));
    }

    @Test
    void scheduledJobMovesOnlyWhenDue() {
        Instant now = Instant.parse("2026-05-13T00:00:00Z");
        Instant runAt = now.plusSeconds(30);
        backend.schedule(JobEnvelope.scheduled("jid-2", "default", "ExampleJob", "{}", 10, now, runAt));

        assertTrue(backend.moveDueScheduled(now, 100).isEmpty());

        assertEquals(List.of("jid-2"), backend.moveDueScheduled(runAt, 100));
        assertTrue(backend.fetch(List.of("default"), "worker-1", runAt, Duration.ofMinutes(5)).isPresent());
    }

    @Test
    void failedJobRetriesThenMovesWhenDue() {
        Instant now = Instant.parse("2026-05-13T00:00:00Z");
        Instant retryAt = now.plusSeconds(30);
        backend.enqueue(JobEnvelope.queued("jid-3", "default", "ExampleJob", "{}", 10, now));
        backend.fetch(List.of("default"), "worker-1", now, Duration.ofMinutes(5)).orElseThrow();

        assertEquals(FailureResult.RETRY, backend.fail("jid-3", "worker-1", now, Optional.of(retryAt), "boom"));
        assertEquals(JobStatus.RETRY_SCHEDULED, backend.load("jid-3").orElseThrow().status());
        assertEquals(List.of("jid-3"), backend.moveDueRetries(retryAt, 100));
    }

    @Test
    void failedJobCanMoveToDead() {
        Instant now = Instant.parse("2026-05-13T00:00:00Z");
        backend.enqueue(JobEnvelope.queued("jid-4", "default", "ExampleJob", "{}", 0, now));
        backend.fetch(List.of("default"), "worker-1", now, Duration.ofMinutes(5)).orElseThrow();

        assertEquals(FailureResult.DEAD, backend.fail("jid-4", "worker-1", now, Optional.empty(), "boom"));
        assertEquals(JobStatus.DEAD, backend.load("jid-4").orElseThrow().status());
    }

    @Test
    void stuckJobIsRequeued() {
        Instant now = Instant.parse("2026-05-13T00:00:00Z");
        backend.enqueue(JobEnvelope.queued("jid-5", "default", "ExampleJob", "{}", 10, now));
        backend.fetch(List.of("default"), "worker-1", now, Duration.ofSeconds(1)).orElseThrow();

        assertEquals(List.of("jid-5"), backend.requeueStuck(now.plusSeconds(2), 100));
        assertEquals(JobStatus.PROCESSING, backend.fetch(List.of("default"), "worker-2", now.plusSeconds(2), Duration.ofMinutes(5))
                .orElseThrow()
                .envelope()
                .status());
    }

    private static Config config() {
        Config config = new Config();
        config.useSingleServer().setAddress(VALKEY.redisAddress());
        return config;
    }
}
