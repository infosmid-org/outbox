package org.infosmid.outbox;

import java.util.Collection;
import java.util.List;
import java.util.Map;

/**
 * Publishes events to the outbox (UC-001 Publish Events).
 *
 * <p>Every method joins the unit of work of the Publishing Application when one is active, so the
 * business change and its events commit together or not at all (UC-001 BR-001). Without an active
 * unit of work, the outbox commits the events of one submission together in a unit of work of its
 * own (UC-001 A6).
 */
public interface OutboxPublisher {

    /**
     * UC-001 steps 2 to 6: publishes one event.
     *
     * @return the stored message
     * @throws EventRejectedException when the outbox refuses the event (UC-001 A1, A2, A3, A4, A8)
     */
    PublishedMessage publish(OutboxEvent event);

    /** UC-001 steps 2 to 6: publishes one event without a correlation id or properties. */
    default PublishedMessage publish(String messageType, String payload) {
        return publish(new OutboxEvent(messageType, payload));
    }

    /** UC-001 steps 2 to 6: publishes one event with properties and without a correlation id. */
    default PublishedMessage publish(String messageType, String payload, Map<String, String> properties) {
        return publish(new OutboxEvent(messageType, payload, properties));
    }

    /**
     * UC-001 steps 2 to 6: publishes a collection of events as a whole (UC-001 BR-012).
     *
     * @return the stored messages, in the order of the events; empty for an empty collection (UC-001 A7)
     * @throws EventRejectedException when the outbox refuses one or more events; it then stores none
     */
    List<PublishedMessage> publishAll(Collection<OutboxEvent> events);
}
