package io.jsidekiq.core;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

public interface JobBackend {
    String enqueue(JobEnvelope envelope);

    String schedule(JobEnvelope envelope);

    Optional<FetchedJob> fetch(List<String> queues, String workerId, Instant now, Duration lease);

    void ackSuccess(String jid, String workerId, Instant now, boolean deleteOnSuccess);

    void skipLocked(String jid, String workerId, Instant now, String reason);

    FailureResult fail(String jid, String workerId, Instant now, Optional<Instant> retryAt, String error);

    List<String> moveDueScheduled(Instant now, int limit);

    List<String> moveDueRetries(Instant now, int limit);

    List<String> requeueStuck(Instant now, int limit);

    Optional<JobEnvelope> load(String jid);
}
