package org.infosmid.outbox;

import java.time.Instant;

/**
 * One destination of a message type (entity OUTBOX_MESSAGE_TYPE_DESTINATION).
 *
 * @param kind          the kind of destination
 * @param name          the name that the destination type gives; {@code null} means the delivery channel
 * @param startAt       the start point: only messages received at or after it go to the destination
 * @param deactivatedAt the time the destination was removed from the definition; {@code null} while it is named
 */
public record MessageTypeDestination(DestinationKind kind, String name, Instant startAt, Instant deactivatedAt) {
}
