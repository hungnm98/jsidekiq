package io.jsidekiq.redisson;

import io.jsidekiq.core.FailureResult;
import io.jsidekiq.core.FetchedJob;
import io.jsidekiq.core.JobBackend;
import io.jsidekiq.core.JobEnvelope;
import io.jsidekiq.core.JobStatus;
import io.jsidekiq.lua.LuaScripts;
import io.jsidekiq.redis.RedisScriptExecutor;
import io.jsidekiq.redis.ScriptReturnType;
import org.redisson.api.RedissonClient;
import org.redisson.client.codec.StringCodec;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public final class RedissonJobBackend implements JobBackend {
    private final RedissonClient redisson;
    private final RedisScriptExecutor scripts;
    private final String namespace;

    public RedissonJobBackend(RedissonClient redisson, String namespace) {
        this.redisson = redisson;
        this.scripts = new RedissonScriptExecutor(redisson);
        this.namespace = namespace;
    }

    @Override
    public String enqueue(JobEnvelope envelope) {
        return scripts.eval(LuaScripts.ENQUEUE,
                List.of(jobKey(envelope.jid()), queueKey(envelope.queue()), queuesKey(), statsKey()),
                List.of(envelope.jid(), envelope.queue(), envelope.handlerClass(), envelope.payloadJson(),
                        Integer.toString(envelope.maxRetries()), millis(envelope.createdAt())),
                ScriptReturnType.VALUE);
    }

    @Override
    public String schedule(JobEnvelope envelope) {
        return scripts.eval(LuaScripts.SCHEDULE,
                List.of(jobKey(envelope.jid()), scheduleKey(), queuesKey(), statsKey()),
                List.of(envelope.jid(), envelope.queue(), envelope.handlerClass(), envelope.payloadJson(),
                        Integer.toString(envelope.maxRetries()), millis(envelope.createdAt()), millis(envelope.runAt())),
                ScriptReturnType.VALUE);
    }

    @Override
    public Optional<FetchedJob> fetch(List<String> queues, String workerId, Instant now, Duration lease) {
        if (queues.isEmpty()) {
            return Optional.empty();
        }
        List<String> keys = new java.util.ArrayList<>();
        queues.stream().map(this::queueKey).forEach(keys::add);
        keys.add(processingKey());
        String jid = scripts.eval(LuaScripts.FETCH, keys,
                List.of(namespace, millis(now), millis(now.plus(lease)), workerId),
                ScriptReturnType.VALUE);
        if (jid == null) {
            return Optional.empty();
        }
        return load(jid).map(envelope -> new FetchedJob(jid, envelope));
    }

    @Override
    public void ackSuccess(String jid, String workerId, Instant now, boolean deleteOnSuccess) {
        scripts.eval(LuaScripts.ACK_SUCCESS,
                List.of(jobKey(jid), processingKey(), statsKey()),
                List.of(jid, workerId, millis(now), Boolean.toString(deleteOnSuccess)),
                ScriptReturnType.INTEGER);
    }

    @Override
    public void skipLocked(String jid, String workerId, Instant now, String reason) {
        scripts.eval(LuaScripts.SKIP_LOCKED,
                List.of(jobKey(jid), processingKey(), statsKey()),
                List.of(jid, workerId, millis(now), reason == null ? "LOCKED" : reason),
                ScriptReturnType.INTEGER);
    }

    @Override
    public FailureResult fail(String jid, String workerId, Instant now, Optional<Instant> retryAt, String error) {
        String result = scripts.eval(LuaScripts.FAIL,
                List.of(jobKey(jid), processingKey(), retryKey(), deadKey(), statsKey()),
                List.of(jid, workerId, millis(now), retryAt.map(RedissonJobBackend::millis).orElse(""), error == null ? "" : error),
                ScriptReturnType.VALUE);
        return FailureResult.valueOf(result);
    }

    @Override
    public List<String> moveDueScheduled(Instant now, int limit) {
        return scripts.eval(LuaScripts.MOVE_DUE,
                List.of(scheduleKey(), statsKey()),
                List.of(namespace, millis(now), Integer.toString(limit), JobStatus.SCHEDULED.name(), "scheduled_moved"),
                ScriptReturnType.MULTI);
    }

    @Override
    public List<String> moveDueRetries(Instant now, int limit) {
        return scripts.eval(LuaScripts.MOVE_DUE,
                List.of(retryKey(), statsKey()),
                List.of(namespace, millis(now), Integer.toString(limit), JobStatus.RETRY_SCHEDULED.name(), "retry_moved"),
                ScriptReturnType.MULTI);
    }

    @Override
    public List<String> requeueStuck(Instant now, int limit) {
        return scripts.eval(LuaScripts.REQUEUE_STUCK,
                List.of(processingKey(), statsKey()),
                List.of(namespace, millis(now), Integer.toString(limit)),
                ScriptReturnType.MULTI);
    }

    @Override
    public Optional<JobEnvelope> load(String jid) {
        Map<String, String> values = redisson.<String, String>getMap(jobKey(jid), StringCodec.INSTANCE).readAllMap();
        if (values.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(new JobEnvelope(
                require(values, "jid"),
                require(values, "queue"),
                require(values, "handlerClass"),
                require(values, "payloadJson"),
                JobStatus.valueOf(require(values, "status")),
                parseInt(values.get("retryCount")),
                parseInt(values.get("maxRetries")),
                instant(values.get("createdAt")),
                instant(values.get("enqueuedAt")),
                instant(values.get("runAt")),
                instant(values.get("startedAt")),
                instant(values.get("finishedAt")),
                instant(values.get("leaseUntil")),
                values.get("workerId"),
                values.get("lastError"),
                instant(values.get("lastErrorAt"))
        ));
    }

    private static String require(Map<String, String> values, String field) {
        String value = values.get(field);
        if (value == null) {
            throw new IllegalStateException("Missing job field " + field);
        }
        return value;
    }

    private static int parseInt(String value) {
        return value == null ? 0 : Integer.parseInt(value);
    }

    private static Instant instant(String value) {
        return value == null ? null : Instant.ofEpochMilli(Long.parseLong(value));
    }

    private static String millis(Instant instant) {
        return Long.toString(instant.toEpochMilli());
    }

    private String jobKey(String jid) {
        return namespace + ":job:" + jid;
    }

    private String queueKey(String queue) {
        return namespace + ":queue:" + queue;
    }

    private String queuesKey() {
        return namespace + ":queues";
    }

    private String scheduleKey() {
        return namespace + ":schedule";
    }

    private String retryKey() {
        return namespace + ":retry";
    }

    private String deadKey() {
        return namespace + ":dead";
    }

    private String processingKey() {
        return namespace + ":processing";
    }

    private String statsKey() {
        return namespace + ":stats";
    }
}
