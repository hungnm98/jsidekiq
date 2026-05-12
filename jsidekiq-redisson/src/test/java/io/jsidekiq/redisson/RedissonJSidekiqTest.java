package io.jsidekiq.redisson;

import io.jsidekiq.core.JobHandler;
import io.jsidekiq.core.JobLock;
import io.jsidekiq.core.JobStatus;
import io.jsidekiq.core.LockLease;
import io.jsidekiq.test.ValkeyContainer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.redisson.Redisson;
import org.redisson.config.Config;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Testcontainers
class RedissonJSidekiqTest {
    @Container
    static final ValkeyContainer VALKEY = new ValkeyContainer();

    private static CountDownLatch latch;

    @BeforeEach
    void resetLatch() {
        latch = new CountDownLatch(1);
    }

    @Test
    void createsRuntimeFromRedisUrlAndRegisteredJobs() throws Exception {
        try (var runtime = RedissonJSidekiq.create(
                VALKEY.redisAddress(),
                RedissonJSidekiq.job(ExampleJob.class, Payload.class, new ExampleJob())
        ).start()) {
            runtime.client().enqueue(ExampleJob.class, new Payload("hello"));
            assertTrue(latch.await(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void registeredJobCanUsePayloadBasedRedisLock() throws Exception {
        AtomicInteger handled = new AtomicInteger();
        try (var runtime = RedissonJSidekiq.builder(VALKEY.redisAddress())
                .concurrency(2)
                .register(
                        LockingJob.class,
                        Payload.class,
                        new LockingJob(handled),
                        "default",
                        3,
                        JobLock.redis(payload -> "example:" + payload.value(), java.time.Duration.ofSeconds(30))
                )
                .build()
                .start()) {
            runtime.client().enqueue(LockingJob.class, new Payload("same"));
            assertTrue(latch.await(5, TimeUnit.SECONDS));
        }
        assertEquals(1, handled.get());
    }

    @Test
    void heldRedisLockPreventsHandlerExecution() throws Exception {
        var redisson = Redisson.create(redisConfig());
        var backend = new RedissonJobBackend(redisson, "jsidekiq:default");
        try (LockLease ignored = new RedissonJobLockBackend(redisson, "jsidekiq:default")
                .tryAcquire("example:busy", Duration.ofSeconds(30));
             var runtime = RedissonJSidekiq.builder(VALKEY.redisAddress())
                     .register(
                             LockingJob.class,
                             Payload.class,
                             new LockingJob(new AtomicInteger()),
                             "default",
                             3,
                             JobLock.redis(payload -> "example:" + payload.value(), Duration.ofSeconds(30))
                     )
                     .build()
                     .start()) {
            String jid = runtime.client().enqueue(LockingJob.class, new Payload("busy"));

            assertFalse(latch.await(500, TimeUnit.MILLISECONDS));
            assertTrue(awaitStatus(backend, jid, JobStatus.SKIPPED));
        } finally {
            redisson.shutdown();
        }
    }

    private static boolean awaitStatus(RedissonJobBackend backend, String jid, JobStatus status) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            if (backend.load(jid).filter(job -> job.status() == status).isPresent()) {
                return true;
            }
            Thread.sleep(25);
        }
        return false;
    }

    private static Config redisConfig() {
        var config = new Config();
        config.useSingleServer().setAddress(VALKEY.redisAddress());
        return config;
    }

    record Payload(String value) {
    }

    static final class ExampleJob implements JobHandler<Payload> {
        @Override
        public void handle(Payload payload) {
            latch.countDown();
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
            latch.countDown();
        }
    }
}
