package org.infosmid.outbox;

import java.util.List;

/**
 * Receives a queue's outstanding messages in timestamp order.
 *
 * <p>The contract is deliberately narrow, because it carries the delivery guarantees:
 *
 * <ul>
 *   <li>All messages passed in one call belong to the same queue, and are ordered by
 *       {@code createdAt} ascending. A worker never interleaves two calls for one queue.</li>
 *   <li>The call is made at least once. If it throws, the batch is not marked published,
 *       its attempt counter is incremented, and the queue is retried after a backoff.</li>
 *   <li>Returning normally is the acknowledgement. Publish to the broker inside this method
 *       and let it return afterwards; marking published before the broker has the message
 *       converts a crash into data loss.</li>
 * </ul>
 */
@FunctionalInterface
public interface OutboxHandler {

    /**
     * @param queue    the queue being drained
     * @param messages all outstanding messages for that queue, oldest first
     * @throws Exception to signal failure; the batch stays unpublished and is retried
     */
    void handle(String queue, List<OutboxMessage> messages) throws Exception;
}
