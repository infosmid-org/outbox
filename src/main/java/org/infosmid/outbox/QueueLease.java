package org.infosmid.outbox;

/**
 * Proof that a worker owns a queue.
 *
 * <p>The {@code epoch} is a fencing token. It increases every time the queue is acquired,
 * and every write a worker makes carries the epoch it was given. A worker that stalls past
 * its lease and wakes up again cannot mark anything published, because its epoch is stale.
 *
 * @param queue the owned queue
 * @param owner identifier of the worker holding it
 * @param epoch fencing token, incremented on each acquisition
 */
public record QueueLease(String queue, String owner, long epoch) {
}
