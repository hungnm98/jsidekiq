package io.jsidekiq.redisson;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.jsidekiq.core.DefaultJobClient;
import io.jsidekiq.core.JacksonJobSerializer;
import io.jsidekiq.core.JSidekiqRuntime;
import io.jsidekiq.core.JobBackend;
import io.jsidekiq.core.JobHandler;
import io.jsidekiq.core.JobLock;
import io.jsidekiq.core.JobRegistry;
import io.jsidekiq.core.JobSerializer;
import io.jsidekiq.core.QueueDefinition;
import io.jsidekiq.core.RegisteredJob;
import io.jsidekiq.core.SchedulerRuntime;
import io.jsidekiq.core.SidekiqRetryPolicy;
import io.jsidekiq.core.WeightedQueueSelector;
import io.jsidekiq.core.WorkerRuntime;
import org.redisson.Redisson;
import org.redisson.api.RedissonClient;
import org.redisson.config.Config;

import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.random.RandomGenerator;

public final class RedissonJSidekiq {
    private RedissonJSidekiq() {
    }

    public static JSidekiqRuntime create(String redisUrl, RegisteredJob<?>... jobs) {
        return builder(redisUrl).registerAll(Arrays.asList(jobs)).build();
    }

    public static Builder builder(String redisUrl) {
        return new Builder(redisUrl);
    }

    public static <T> RegisteredJob<T> job(
            Class<? extends JobHandler<T>> handlerClass,
            Class<T> payloadType,
            JobHandler<T> handler
    ) {
        return job(handlerClass, payloadType, handler, "default", 10);
    }

    public static <T> RegisteredJob<T> job(
            Class<? extends JobHandler<T>> handlerClass,
            Class<T> payloadType,
            JobHandler<T> handler,
            String queue,
            int maxRetries
    ) {
        return new RegisteredJob<>(handlerClass, payloadType, handler, queue, maxRetries);
    }

    public static <T> RegisteredJob<T> job(
            Class<? extends JobHandler<T>> handlerClass,
            Class<T> payloadType,
            JobHandler<T> handler,
            String queue,
            int maxRetries,
            JobLock<T> lock
    ) {
        return new RegisteredJob<>(handlerClass, payloadType, handler, queue, maxRetries, lock);
    }

    public static final class Builder {
        private final String redisUrl;
        private String namespace = "jsidekiq:default";
        private final List<RegisteredJob<?>> jobs = new ArrayList<>();
        private final List<QueueDefinition> queues = new ArrayList<>(List.of(new QueueDefinition("default", 1)));
        private Clock clock = Clock.systemUTC();
        private JobSerializer serializer = new JacksonJobSerializer(new ObjectMapper());
        private int concurrency = 4;
        private Duration lease = Duration.ofMinutes(5);
        private Duration idleSleep = Duration.ofMillis(200);
        private Duration gracefulTimeout = Duration.ofSeconds(30);
        private Duration schedulerPollInterval = Duration.ofSeconds(1);
        private int schedulerBatchSize = 100;
        private RedissonClient redissonClient;

        private Builder(String redisUrl) {
            if (redisUrl == null || redisUrl.isBlank()) {
                throw new IllegalArgumentException("redisUrl must not be blank");
            }
            this.redisUrl = redisUrl;
        }

        public Builder namespace(String namespace) {
            if (namespace == null || namespace.isBlank()) {
                throw new IllegalArgumentException("namespace must not be blank");
            }
            this.namespace = namespace;
            return this;
        }

        public Builder queue(String name, int weight) {
            if (queues.size() == 1 && "default".equals(queues.getFirst().name()) && queues.getFirst().weight() == 1) {
                queues.clear();
            }
            queues.add(new QueueDefinition(name, weight));
            return this;
        }

        public Builder queues(List<QueueDefinition> queues) {
            if (queues == null || queues.isEmpty()) {
                throw new IllegalArgumentException("queues must not be empty");
            }
            this.queues.clear();
            this.queues.addAll(queues);
            return this;
        }

        public <T> Builder register(
                Class<? extends JobHandler<T>> handlerClass,
                Class<T> payloadType,
                JobHandler<T> handler
        ) {
            return register(handlerClass, payloadType, handler, "default", 10);
        }

        public <T> Builder register(
                Class<? extends JobHandler<T>> handlerClass,
                Class<T> payloadType,
                JobHandler<T> handler,
                String queue,
                int maxRetries
        ) {
            jobs.add(job(handlerClass, payloadType, handler, queue, maxRetries));
            return this;
        }

        public <T> Builder register(
                Class<? extends JobHandler<T>> handlerClass,
                Class<T> payloadType,
                JobHandler<T> handler,
                String queue,
                int maxRetries,
                JobLock<T> lock
        ) {
            jobs.add(job(handlerClass, payloadType, handler, queue, maxRetries, lock));
            return this;
        }

        public Builder register(RegisteredJob<?> job) {
            jobs.add(Objects.requireNonNull(job, "job"));
            return this;
        }

        public Builder registerAll(List<RegisteredJob<?>> jobs) {
            jobs.forEach(this::register);
            return this;
        }

        public Builder clock(Clock clock) {
            this.clock = Objects.requireNonNull(clock, "clock");
            return this;
        }

        public Builder serializer(JobSerializer serializer) {
            this.serializer = Objects.requireNonNull(serializer, "serializer");
            return this;
        }

        public Builder concurrency(int concurrency) {
            if (concurrency <= 0) {
                throw new IllegalArgumentException("concurrency must be > 0");
            }
            this.concurrency = concurrency;
            return this;
        }

        public Builder lease(Duration lease) {
            this.lease = requirePositive(lease, "lease");
            return this;
        }

        public Builder idleSleep(Duration idleSleep) {
            this.idleSleep = requirePositive(idleSleep, "idleSleep");
            return this;
        }

        public Builder gracefulTimeout(Duration gracefulTimeout) {
            this.gracefulTimeout = requirePositive(gracefulTimeout, "gracefulTimeout");
            return this;
        }

        public Builder schedulerPollInterval(Duration schedulerPollInterval) {
            this.schedulerPollInterval = requirePositive(schedulerPollInterval, "schedulerPollInterval");
            return this;
        }

        public Builder schedulerBatchSize(int schedulerBatchSize) {
            if (schedulerBatchSize <= 0) {
                throw new IllegalArgumentException("schedulerBatchSize must be > 0");
            }
            this.schedulerBatchSize = schedulerBatchSize;
            return this;
        }

        public Builder redissonClient(RedissonClient redissonClient) {
            this.redissonClient = Objects.requireNonNull(redissonClient, "redissonClient");
            return this;
        }

        public JSidekiqRuntime build() {
            RedissonClient client = redissonClient == null ? createRedissonClient() : redissonClient;
            boolean ownsClient = redissonClient == null;
            JobBackend backend = new RedissonJobBackend(client, namespace);
            JobRegistry registry = new JobRegistry();
            jobs.forEach(registry::register);

            DefaultJobClient jobClient = new DefaultJobClient(backend, registry, serializer, clock);
            WorkerRuntime workerRuntime = new WorkerRuntime(
                    backend,
                    registry,
                    serializer,
                    new SidekiqRetryPolicy(RandomGenerator.getDefault()),
                    new RedissonJobLockBackend(client, namespace),
                    new WeightedQueueSelector(queues),
                    clock,
                    concurrency,
                    lease,
                    idleSleep,
                    gracefulTimeout
            );
            SchedulerRuntime schedulerRuntime = new SchedulerRuntime(
                    backend,
                    clock,
                    schedulerPollInterval,
                    schedulerBatchSize
            );
            return new JSidekiqRuntime(jobClient, workerRuntime, schedulerRuntime, ownsClient ? client::shutdown : () -> {
            });
        }

        private RedissonClient createRedissonClient() {
            Config config = new Config();
            config.useSingleServer().setAddress(redisUrl);
            return Redisson.create(config);
        }

        private static Duration requirePositive(Duration duration, String name) {
            Objects.requireNonNull(duration, name);
            if (duration.isZero() || duration.isNegative()) {
                throw new IllegalArgumentException(name + " must be positive");
            }
            return duration;
        }
    }
}
