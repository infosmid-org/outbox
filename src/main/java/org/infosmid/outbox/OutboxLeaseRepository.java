package org.infosmid.outbox;

import java.time.Duration;
import java.util.List;
import java.util.Optional;

/**
 * The persistence contract behind the relay: who owns which queue, which messages are
 * outstanding, and which of them have been delivered.
 *
 * <p>Every method that changes state verifies the {@link QueueLease#epoch()}. That check is
 * what makes a stalled worker harmless rather than dangerous.
 */
public interface OutboxLeaseRepository {

    /**
     * Atomically picks one queue that has outstanding messages and no live lease, and takes
     * it. Returns empty when every queue with work is held by someone else.
     */
    Optional<QueueLease> acquireNext(String owner, Duration leaseDuration);

    /** Extends a lease. Returns false when the lease was lost (expired and taken over). */
    boolean renew(QueueLease lease, Duration leaseDuration);

    /**
     * Gives the queue back. {@code unavailableFor} is a delay before anyone may take it
     * again: zero after a clean drain, a backoff after a failure.
     */
    void release(QueueLease lease, Duration unavailableFor);

    /**
     * All outstanding messages for the leased queue, oldest first.
     *
     * @param maxEvents maximum rows to return, or a non-positive value for every row
     */
    List<OutboxMessage> claimBatch(QueueLease lease, int maxEvents);

    /**
     * Marks the messages published, in one statement, only while the lease is still valid.
     *
     * @return rows actually marked; fewer than {@code messages.size()} means the lease was lost
     */
    int acknowledge(QueueLease lease, List<OutboxMessage> messages);

    /** Records a failed delivery: increments attempts and stores the error. */
    void recordFailure(QueueLease lease, List<OutboxMessage> messages, Throwable error);
}
