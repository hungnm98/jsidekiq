# jSidekiq

jSidekiq is a core-first Java background job runtime backed by Valkey/Redis.

## Baseline

- Java 21 minimum release target.
- Java 25 compatibility verified.
- Spring Boot 4.0.6 starter.
- Redisson 4.3.1 client integration.
- Valkey/Redis queue state transitions implemented with Lua scripts.

## Modules

- `jsidekiq-core`: core API, serialization, retry policy, queue selection, worker runtime, and scheduler runtime.
- `jsidekiq-redis-spi`: Redis script execution abstraction.
- `jsidekiq-valkey-lua`: packaged Lua scripts for atomic queue state transitions.
- `jsidekiq-redisson`: Redisson-backed `JobBackend` implementation.
- `jsidekiq-spring-boot-autoconfigure`: Spring Boot 4 auto-configuration.
- `jsidekiq-spring-boot-starter`: user-facing starter dependency.
- `jsidekiq-test`: Testcontainers helpers for Valkey-backed tests.
- `examples/example-spring-basic`: executable Spring Boot example.

## Implemented P0 Surface

- `JobClient.enqueue`, `performIn`, and `performAt`.
- `JobHandler<T>` and `@JSidekiqJob`.
- Lua-backed enqueue, schedule, fetch, ack, retry/dead failure handling, due-job movement, and stuck-job requeue.
- Worker runtime with bounded concurrency and processing leases.
- Scheduler runtime for scheduled/retry/stuck jobs.
- Redisson core factory for simple non-Spring startup from a Redis URL.
- Spring Boot autoconfiguration and starter.
- Testcontainers-backed Valkey integration tests.

Deferred intentionally: dashboard, actuator, unique jobs, rate limiting, cron, batches, OpenTelemetry, and full dashboard auth.

## Core Usage

Use the core API when you want to run jSidekiq without Spring Boot auto-configuration. The Redisson module provides a small factory for the common case, while still exposing the full lower-level API when you need it.

Add the core runtime pieces:

```xml
<dependency>
  <groupId>io.jsidekiq</groupId>
  <artifactId>jsidekiq-core</artifactId>
  <version>0.1.0-SNAPSHOT</version>
</dependency>
<dependency>
  <groupId>io.jsidekiq</groupId>
  <artifactId>jsidekiq-redisson</artifactId>
  <version>0.1.0-SNAPSHOT</version>
</dependency>
```

Define a plain job handler:

```java
public final class SendEmailJob implements JobHandler<SendEmailPayload> {
    @Override
    public void handle(SendEmailPayload payload) {
        // send email
    }
}
```

Start jSidekiq with a Redis URL and the jobs you want to register:

```java
List<RegisteredJob<?>> jobs = List.of(
        RedissonJSidekiq.job(SendEmailJob.class, SendEmailPayload.class, new SendEmailJob()),
        RedissonJSidekiq.job(ResizeImageJob.class, ResizeImagePayload.class, new ResizeImageJob()),
        RedissonJSidekiq.job(GenerateInvoiceJob.class, GenerateInvoicePayload.class, new GenerateInvoiceJob())
);

try (JSidekiqRuntime runtime = RedissonJSidekiq.create(
        "redis://localhost:6379",
        jobs.toArray(RegisteredJob[]::new)
).start()) {
    JobClient jobClient = runtime.client();
    jobClient.enqueue(SendEmailJob.class, new SendEmailPayload(userId));
    jobClient.performIn(ResizeImageJob.class, new ResizeImagePayload(imageId), Duration.ofSeconds(30));
}
```

Use the builder when you want to override defaults:

```java
try (JSidekiqRuntime runtime = RedissonJSidekiq.builder("redis://localhost:6379")
        .namespace("jsidekiq:myapp")
        .queue("critical", 5)
        .queue("default", 1)
        .concurrency(8)
        .lease(Duration.ofMinutes(10))
        .schedulerPollInterval(Duration.ofSeconds(1))
        .register(SendEmailJob.class, SendEmailPayload.class, new SendEmailJob(), "critical", 3)
        .register(ResizeImageJob.class, ResizeImagePayload.class, new ResizeImageJob(), "media", 5)
        .register(GenerateInvoiceJob.class, GenerateInvoicePayload.class, new GenerateInvoiceJob(), "default", 3)
        .build()
        .start()) {
    runtime.client().enqueue(SendEmailJob.class, new SendEmailPayload(userId));
}
```

The simple factory uses these defaults:

```text
namespace = jsidekiq:default
queues = default:1
concurrency = 4
lease = 5m
idle sleep = 200ms
graceful timeout = 30s
scheduler poll interval = 1s
scheduler batch size = 100
serializer = Jackson ObjectMapper
retry = Sidekiq-like retry policy
job lock = disabled by default
```

For full control, you can still wire every component manually:

```java
Config redisConfig = new Config();
redisConfig.useSingleServer().setAddress("redis://localhost:6379");
RedissonClient redisson = Redisson.create(redisConfig);

JobBackend backend = new RedissonJobBackend(redisson, "jsidekiq:myapp");
JobSerializer serializer = new JacksonJobSerializer(new ObjectMapper());
JobRegistry registry = new JobRegistry();
registry.register(RedissonJSidekiq.job(
        SendEmailJob.class,
        SendEmailPayload.class,
        new SendEmailJob(),
        "default",
        3
));

Clock clock = Clock.systemUTC();
JobClient jobClient = new DefaultJobClient(backend, registry, serializer, clock);

WorkerRuntime workerRuntime = new WorkerRuntime(
        backend,
        registry,
        serializer,
        new SidekiqRetryPolicy(RandomGenerator.getDefault()),
        new WeightedQueueSelector(List.of(new QueueDefinition("default", 1))),
        clock,
        4,
        Duration.ofMinutes(5),
        Duration.ofMillis(200),
        Duration.ofSeconds(30)
);

SchedulerRuntime schedulerRuntime = new SchedulerRuntime(
        backend,
        clock,
        Duration.ofSeconds(1),
        100
);

workerRuntime.start();
schedulerRuntime.start();
```

Handler-level Redis locks are optional and disabled by default. Keep the lock policy in registration so the handler stays focused on business logic:

```java
RedissonJSidekiq.job(
        SendEmailJob.class,
        SendEmailPayload.class,
        new SendEmailJob(),
        "mailers",
        5,
        JobLock.redis(payload -> "send-email:" + payload.userId(), Duration.ofMinutes(10))
)
```

The lock key is computed from the deserialized payload. If another worker already holds the lock, the handler is not called and the job is marked `SKIPPED`; it is not retried and does not consume a retry attempt. The Redis lock is released after `handle` returns and also expires automatically after its TTL if the process dies.

The client supports immediate or scheduled work:

```java
jobClient.enqueue(SendEmailJob.class, new SendEmailPayload(userId));
jobClient.performIn(SendEmailJob.class, new SendEmailPayload(userId), Duration.ofMinutes(5));
jobClient.performAt(SendEmailJob.class, new SendEmailPayload(userId), Instant.now().plusSeconds(3600));
```

When manually wiring, stop the runtimes and close Redisson on shutdown:

```java
schedulerRuntime.close();
workerRuntime.close();
redisson.shutdown();
```

## Spring Boot Usage

Add the starter:

```xml
<dependency>
  <groupId>io.jsidekiq</groupId>
  <artifactId>jsidekiq-spring-boot-starter</artifactId>
  <version>0.1.0-SNAPSHOT</version>
</dependency>
```

Define a Spring-managed job:

```java
@Component
@JSidekiqJob(queue = "default", retry = 3)
public final class SendEmailJob implements JobHandler<SendEmailPayload> {
    @Override
    public void handle(SendEmailPayload payload) {
        // send email
    }
}
```

Inject `JobClient` anywhere in the app and enqueue work:

```java
jobClient.enqueue(SendEmailJob.class, new SendEmailPayload(userId));
jobClient.performIn(SendEmailJob.class, new SendEmailPayload(userId), Duration.ofMinutes(5));
jobClient.performAt(SendEmailJob.class, new SendEmailPayload(userId), Instant.now().plusSeconds(3600));
```

Minimal Spring configuration:

```yaml
jsidekiq:
  namespace: jsidekiq:myapp
  redis:
    address: redis://localhost:6379
  queues:
    - name: default
      weight: 1
  worker:
    concurrency: 4
    lease: 5m
  scheduler:
    poll-interval: 1s
```

## Recovery Behavior

Implemented:

- If a worker process stops while a job is `PROCESSING`, the job remains in the processing zset with a `leaseUntil` timestamp.
- `SchedulerRuntime` calls `requeueStuck`, which moves expired processing jobs back to their original ready queue.
- Success ack and failure transitions validate both current state and `workerId`, so a different worker cannot ack or fail a claimed job.
- Failed jobs either move to the retry zset with a due timestamp or to the dead zset when retry is exhausted.
- Scheduled and retry jobs keep their original queue and move back to the ready queue when due.

Not implemented yet:

- Manual dashboard/API “kill job” action.
- Active cancellation of a currently running Java thread.
- Heartbeat extension for jobs that legitimately run longer than the initial lease.
- Graceful dead-lettering for jobs abandoned repeatedly after a configurable stuck retry limit.
- Pause/resume queues, unique jobs, rate limiting, and operational dashboard actions.

For the current P0, a stopped worker process is covered by lease expiry plus stuck-job requeue. A user/admin “kill job” workflow is not covered yet.

## Verification

Run the full build and integration test suite with Homebrew OpenJDK 25:

```sh
JAVA_HOME=/opt/homebrew/opt/openjdk@25 PATH="$JAVA_HOME/bin:$PATH" mvn -B verify
```

If using a real Java 21 install:

```sh
JAVA_HOME=/opt/homebrew/opt/openjdk@21 PATH="$JAVA_HOME/bin:$PATH" mvn -B verify
```

The current suite covers serializer behavior, retry policy, queue selection, job registry lookup, worker runtime success/failure handling, scheduler ticks, Lua-backed enqueue/fetch/ack/fail/scheduled/retry/stuck recovery, duplicate job rejection, wrong-worker protection, the Redisson core factory, and the Spring Boot example executing a real handler against Valkey.
