package org.infosmid.outbox;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * A message handed to a Subscriber by a subscribe call (UC-004 step 6).
 *
 * @param payload the JSON document of the message
 */
public record HandedOverMessage(UUID messageId, String messageType, String correlationId, Instant receivedAt,
        String payload, List<OutboxProperty> properties) {
}
