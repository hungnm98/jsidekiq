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
- Spring Boot autoconfiguration and starter.
- Testcontainers-backed Valkey integration tests.

Deferred intentionally: dashboard, actuator, unique jobs, rate limiting, cron, batches, OpenTelemetry, and full dashboard auth.

## Core Usage

Use the core API when you want to run jSidekiq without Spring Boot auto-configuration, or when you want full control over the backend, runtime lifecycle, and handler registry.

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

Wire the backend, registry, client, worker, and scheduler explicitly:

```java
Config redisConfig = new Config();
redisConfig.useSingleServer().setAddress("redis://localhost:6379");

RedissonClient redisson = Redisson.create(redisConfig);
JobBackend backend = new RedissonJobBackend(redisson, "jsidekiq:myapp");
JobSerializer serializer = new JacksonJobSerializer(new ObjectMapper());

JobRegistry registry = new JobRegistry();
registry.register(new RegisteredJob<>(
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

Enqueue immediate or scheduled work:

```java
jobClient.enqueue(SendEmailJob.class, new SendEmailPayload(userId));
jobClient.performIn(SendEmailJob.class, new SendEmailPayload(userId), Duration.ofMinutes(5));
jobClient.performAt(SendEmailJob.class, new SendEmailPayload(userId), Instant.now().plusSeconds(3600));
```

On shutdown, stop the runtimes and close Redisson:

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

The current suite covers serializer behavior, retry policy, queue selection, job registry lookup, worker runtime success/failure handling, scheduler ticks, Lua-backed enqueue/fetch/ack/fail/scheduled/retry/stuck recovery, duplicate job rejection, wrong-worker protection, and the Spring Boot example executing a real handler against Valkey.
