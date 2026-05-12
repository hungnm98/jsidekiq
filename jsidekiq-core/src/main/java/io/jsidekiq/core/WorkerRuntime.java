package io.jsidekiq.core;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public final class WorkerRuntime implements AutoCloseable {
    private final JobBackend backend;
    private final JobRegistry registry;
    private final JobSerializer serializer;
    private final RetryPolicy retryPolicy;
    private final JobLockBackend lockBackend;
    private final WeightedQueueSelector queueSelector;
    private final Clock clock;
    private final String workerId;
    private final int concurrency;
    private final Duration lease;
    private final Duration idleSleep;
    private final Duration gracefulTimeout;
    private final ExecutorService executor;
    private final Semaphore permits;
    private final AtomicBoolean running = new AtomicBoolean();
    private Thread coordinator;

    public WorkerRuntime(
            JobBackend backend,
            JobRegistry registry,
            JobSerializer serializer,
            RetryPolicy retryPolicy,
            WeightedQueueSelector queueSelector,
            Clock clock,
            int concurrency,
            Duration lease,
            Duration idleSleep,
            Duration gracefulTimeout
    ) {
        this(backend, registry, serializer, retryPolicy, new NoopJobLockBackend(), queueSelector, clock, concurrency,
                lease, idleSleep, gracefulTimeout);
    }

    public WorkerRuntime(
            JobBackend backend,
            JobRegistry registry,
            JobSerializer serializer,
            RetryPolicy retryPolicy,
            JobLockBackend lockBackend,
            WeightedQueueSelector queueSelector,
            Clock clock,
            int concurrency,
            Duration lease,
            Duration idleSleep,
            Duration gracefulTimeout
    ) {
        this.backend = backend;
        this.registry = registry;
        this.serializer = serializer;
        this.retryPolicy = retryPolicy;
        this.lockBackend = lockBackend;
        this.queueSelector = queueSelector;
        this.clock = clock;
        this.workerId = UUID.randomUUID().toString();
        this.concurrency = concurrency;
        this.lease = lease;
        this.idleSleep = idleSleep;
        this.gracefulTimeout = gracefulTimeout;
        this.executor = Executors.newFixedThreadPool(concurrency);
        this.permits = new Semaphore(concurrency);
    }

    public void start() {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        coordinator = Thread.ofPlatform().name("jsidekiq-worker-coordinator").start(this::runLoop);
    }

    private void runLoop() {
        while (running.get()) {
            if (!acquirePermit()) {
                return;
            }
            Optional<FetchedJob> fetched;
            try {
                fetched = backend.fetch(queueSelector.nextFetchOrder(), workerId, clock.instant(), lease);
            } catch (RuntimeException e) {
                permits.release();
                if (!running.get()) {
                    return;
                }
                sleep(idleSleep);
                continue;
            }
            if (fetched.isEmpty()) {
                permits.release();
                sleep(idleSleep);
                continue;
            }
            executor.execute(() -> {
                try {
                    execute(fetched.get());
                } finally {
                    permits.release();
                }
            });
        }
    }

    private boolean acquirePermit() {
        try {
            permits.acquire();
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private void execute(FetchedJob fetched) {
        JobEnvelope envelope = fetched.envelope();
        try {
            RegisteredJob job = registry.require(envelope.handlerClass());
            Object payload = serializer.deserialize(envelope.payloadJson(), job.payloadType());
            Optional<String> lockKey = job.lock().key(payload);
            if (lockKey.isPresent()) {
                try (LockLease lock = lockBackend.tryAcquire(lockKey.get(), job.lock().ttl())) {
                    if (!lock.acquired()) {
                        backend.skipLocked(envelope.jid(), workerId, clock.instant(), "LOCKED:" + lockKey.get());
                        return;
                    }
                    job.handler().handle(payload);
                    backend.ackSuccess(envelope.jid(), workerId, clock.instant(), true);
                }
            } else {
                job.handler().handle(payload);
                backend.ackSuccess(envelope.jid(), workerId, clock.instant(), true);
            }
        } catch (Exception e) {
            Instant now = clock.instant();
            Optional<Duration> delay = retryPolicy.nextDelay(envelope.retryCount(), envelope.maxRetries());
            backend.fail(envelope.jid(), workerId, now, delay.map(now::plus), e.getMessage());
        }
    }

    private void sleep(Duration duration) {
        try {
            Thread.sleep(duration.toMillis());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public void close() {
        running.set(false);
        if (coordinator != null) {
            coordinator.interrupt();
        }
        executor.shutdown();
        try {
            if (!executor.awaitTermination(gracefulTimeout.toMillis(), TimeUnit.MILLISECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            executor.shutdownNow();
        }
    }
}
